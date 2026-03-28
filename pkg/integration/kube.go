package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	clientset "github.com/frooooooo/para-sched-api/generated/clientset/versioned"
	paraschedinformers "github.com/frooooooo/para-sched-api/generated/informers/externalversions"
	paraschedclient "k8s.io/kubernetes/pkg/scheduler/para-sched"

	libparsync "github.com/frooooooo/scheduler-lib/parsync"
	libtypes "github.com/frooooooo/scheduler-lib/types"
)

// ParSyncSchedulerIntegration ParSync 调度器集成
type ParSyncSchedulerIntegration struct {
	// ParSync 客户端
	parSyncClient *paraschedclient.ParSyncClient

	// K8s 客户端
	kubeClient kubernetes.Interface

	// 原始调度器
	scheduler *scheduler.Scheduler
}

// NewParSyncSchedulerIntegration 创建集成
func NewParSyncSchedulerIntegration(
	schedulerName string,
	kubeClient kubernetes.Interface,
	parSyncClient clientset.Interface,
	kubeInformerFactory informers.SharedInformerFactory,
	parSyncInformerFactory paraschedinformers.SharedInformerFactory,
) *ParSyncSchedulerIntegration {

	// 创建 ParSync 客户端
	clientConfig := paraschedclient.ClientConfig{
		SchedulerName:     schedulerName,
		HeartbeatInterval: 5 * time.Second,
		ReportInterval:    5 * time.Second,
	}

	client := paraschedclient.NewParSyncClient(
		clientConfig,
		parSyncClient,
		parSyncInformerFactory,
	)

	return &ParSyncSchedulerIntegration{
		parSyncClient: client,
		kubeClient:    kubeClient,
	}
}

// Start 启动集成
func (i *ParSyncSchedulerIntegration) Start(ctx context.Context) error {
	// 设置状态同步函数
	i.parSyncClient.SetStateSyncFunc(i.syncPartitionState)
	// 启动 ParSync 客户端
	return i.parSyncClient.Start(ctx)
}

// syncPartitionState 同步分区状态
func (i *ParSyncSchedulerIntegration) syncPartitionState(ctx context.Context, partitionID int) error {
	// 获取分区管理器
	partitionMgr := i.parSyncClient.GetPartitionManager()
	partitionState := i.parSyncClient.GetPartitionState()
	// 获取该分区的节点列表
	nodeNames := partitionMgr.GetPartitionNodes(partitionID)

	// 从 API Server 获取节点状态
	nodes := make(map[string]*libparsync.NodeData)
	for _, nodeName := range nodeNames {
		node, err := i.kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			continue
		}

		nodeData := convertNodeToData(node)
		nodes[nodeName] = nodeData
	}

	// 更新分区状态
	partitionState.UpdatePartition(partitionID, nodes)

	return nil
}

// SelectCandidates 选择候选节点（替代原有的 selectHost）
func (i *ParSyncSchedulerIntegration) SelectCandidates(
	ctx context.Context,
	pod *v1.Pod,
	nodeScores []framework.NodeScore,
) (*libtypes.CandidateList, error) {
	if !i.parSyncClient.IsReady() {
		return nil, fmt.Errorf("ParSync client not ready")
	}

	// 转换为 lib 类型
	libScores := make([]libtypes.NodeScore, len(nodeScores))
	for i, ns := range nodeScores {
		libScores[i] = libtypes.NodeScore{
			NodeName: ns.Name,
			Score:    ns.Score,
		}
	}

	// 创建适配器
	adapter := &schedulerAdapter{
		scores:       libScores,
		schedulerID:  i.parSyncClient.GetSchedulerID(),
		clusterSize:  len(nodeScores),
		highPriority: isPodHighPriority(pod),
		podKey:       pod.Namespace + "/" + pod.Name,
	}

	// 使用候选选择器
	selector := i.parSyncClient.GetCandidateSelector()
	return selector.SelectCandidates(adapter)
}

// UpdateProbabilityState 概率性更新本地状态
func (i *ParSyncSchedulerIntegration) UpdateProbabilityState(
	pod *v1.Pod,
	candidates *libtypes.CandidateList,
) {
	partitionState := i.parSyncClient.GetPartitionState()
	statsCache := i.parSyncClient.GetStatsCache()
	partitionMgr := i.parSyncClient.GetPartitionManager()
	for idx, candidate := range candidates.Candidates {
		partitionID := partitionMgr.GetPartitionID(candidate.NodeName)

		if idx == 0 {
			// 首选一定更新
			requests := getPodRequests(pod)
			partitionState.AssumePod(
				pod.Namespace+"/"+pod.Name,
				candidate.NodeName,
				partitionID,
				requests,
			)
		} else {
			// 备选按概率更新
			updateProb := statsCache.GetUpdateProbability(idx, partitionID)
			if rand.Float64() < updateProb {
				requests := getPodRequests(pod)
				partitionState.AssumePod(
					pod.Namespace+"/"+pod.Name,
					candidate.NodeName,
					partitionID,
					requests,
				)
			}
		}
	}
}

// BindWithCandidates 使用多候选绑定
func (i *ParSyncSchedulerIntegration) BindWithCandidates(
	ctx context.Context,
	pod *v1.Pod,
	candidates *libtypes.CandidateList,
) error {
	partitionState := i.parSyncClient.GetPartitionState()
	partitionMgr := i.parSyncClient.GetPartitionManager()
	podKey := pod.Namespace + "/" + pod.Name
	// 逐个尝试绑定
	for idx, candidate := range candidates.Candidates {
		err := i.bind(ctx, pod, candidate.NodeName)

		if err == nil {
			// 绑定成功
			result := libtypes.BindingResult{
				PodKey:       podKey,
				NodeName:     candidate.NodeName,
				Rank:         idx,
				Success:      true,
				Timestamp:    time.Now(),
				SchedulerID:  i.parSyncClient.GetSchedulerID(),
				PartitionID:  partitionMgr.GetPartitionID(candidate.NodeName),
				AttemptCount: idx + 1,
			}
			i.parSyncClient.ReportBindingResult(result)

			klog.InfoS("Pod bound successfully",
				"pod", podKey,
				"node", candidate.NodeName,
				"rank", idx)

			return nil
		}

		// 绑定失败，清理假设状态
		partitionID := partitionMgr.GetPartitionID(candidate.NodeName)
		partitionState.ForgetPod(podKey, candidate.NodeName, partitionID)

		if isConflictError(err) {
			klog.V(4).InfoS("Binding conflict, trying next candidate",
				"pod", podKey,
				"node", candidate.NodeName,
				"rank", idx)
			continue
		}

		// 其他错误直接返回
		return err
	}

	// 所有候选都失败
	result := libtypes.BindingResult{
		PodKey:       podKey,
		Rank:         -1,
		Success:      false,
		Timestamp:    time.Now(),
		SchedulerID:  i.parSyncClient.GetSchedulerID(),
		AttemptCount: len(candidates.Candidates),
		ErrorMsg:     "all candidates failed",
	}
	i.parSyncClient.ReportBindingResult(result)

	return fmt.Errorf("all %d candidates failed for pod %s", len(candidates.Candidates), podKey)
}

// bind 执行实际绑定
func (i *ParSyncSchedulerIntegration) bind(ctx context.Context, pod *v1.Pod, nodeName string) error {
	binding := &v1.Binding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pod.Name,
			Namespace: pod.Namespace,
		},
		Target: v1.ObjectReference{
			Kind: "Node",
			Name: nodeName,
		},
	}
	return i.kubeClient.CoreV1().Pods(pod.Namespace).Bind(ctx, binding, metav1.CreateOptions{})
}

// schedulerAdapter 调度器适配器
type schedulerAdapter struct {
	scores       []libtypes.NodeScore
	schedulerID  int
	clusterSize  int
	highPriority bool
	podKey       string
}

func (a *schedulerAdapter) GetNodeScores() []libtypes.NodeScore { return a.scores }
func (a *schedulerAdapter) GetClusterSize() int                 { return a.clusterSize }
func (a *schedulerAdapter) GetSchedulerID() int                 { return a.schedulerID }
func (a *schedulerAdapter) IsHighPriorityPod() bool             { return a.highPriority }
func (a *schedulerAdapter) GetPodKey() string                   { return a.podKey }

// 辅助函数
func isPodHighPriority(pod *v1.Pod) bool {
	if pod.Spec.Priority != nil && *pod.Spec.Priority > 10000 {
		return true
	}
	return false
}
func isConflictError(err error) bool {
	// 检查是否是资源冲突错误
	return strings.Contains(err.Error(), "already exists") ||
		strings.Contains(err.Error(), "conflict") ||
		strings.Contains(err.Error(), "resource version")
}
func getPodRequests(pod *v1.Pod) map[string]int64 {
	requests := make(map[string]int64)
	for _, container := range pod.Spec.Containers {
		for resource, qty := range container.Resources.Requests {
			requests[string(resource)] += qty.MilliValue()
		}
	}
	return requests
}
func convertNodeToData(node *v1.Node) *libparsync.NodeData {
	allocatable := make(map[string]int64)
	for resource, qty := range node.Status.Allocatable {
		allocatable[string(resource)] = qty.MilliValue()
	}
	labels := make(map[string]string)
	for k, v := range node.Labels {
		labels[k] = v
	}

	ready := false
	for _, cond := range node.Status.Conditions {
		if cond.Type == v1.NodeReady && cond.Status == v1.ConditionTrue {
			ready = true
			break
		}
	}

	return &libparsync.NodeData{
		Name:           node.Name,
		Allocatable:    allocatable,
		Allocated:      make(map[string]int64),
		PodAllocations: make(map[string]*libparsync.PodAllocation),
		Ready:          ready,
		Cordoned:       node.Spec.Unschedulable,
		Labels:         labels,
		LastUpdateTime: time.Now(),
	}
}
