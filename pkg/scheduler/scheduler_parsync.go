/*
Copyright 2024 The Godel Scheduler Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scheduler

import (
	"context"
	"fmt"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	libparsync "github.com/frooooooo/scheduler-lib/parsync"
	libtypes "github.com/frooooooo/scheduler-lib/types"
)

// selectCandidatesWithParSync 使用 scheduler-lib 的多候选选择器进行候选选择。
// 当 ParSync 启用且就绪时调用此方法，否则回退到 selectCandidatesDefault。
func (sched *Scheduler) selectCandidatesWithParSync(
	pod *v1.Pod,
	priorityList framework.NodeScoreList,
	diagnosis framework.Diagnosis,
) (ScheduleResult, error) {

	parSyncClient := sched.parSyncClient
	if parSyncClient == nil || !parSyncClient.IsReady() {
		klog.V(4).InfoS("ParSync client not ready, falling back to default",
			"pod", klog.KObj(pod))
		return sched.selectCandidatesDefault(pod, priorityList, diagnosis)
	}

	selector := parSyncClient.GetCandidateSelector()
	if selector == nil {
		klog.V(4).InfoS("ParSync candidate selector not initialized, falling back",
			"pod", klog.KObj(pod))
		return sched.selectCandidatesDefault(pod, priorityList, diagnosis)
	}

	// 构建适配器
	adapter := newPodSchedulerAdapter(
		pod,
		priorityList,
		sched.nodeInfoSnapshot.NumNodes(),
		parSyncClient.GetSchedulerID(),
	)

	// 调用 scheduler-lib 选择候选
	candidateList, err := selector.SelectCandidates(adapter)
	if err != nil {
		klog.V(4).InfoS("ParSync candidate selection failed, falling back to default",
			"pod", klog.KObj(pod), "err", err)
		return sched.selectCandidatesDefault(pod, priorityList, diagnosis)
	}

	if candidateList == nil || len(candidateList.Candidates) == 0 {
		klog.V(4).InfoS("ParSync returned empty candidates, falling back",
			"pod", klog.KObj(pod))
		return sched.selectCandidatesDefault(pod, priorityList, diagnosis)
	}

	// 转换为内部 CandidateNode 格式
	candidates := make([]CandidateNode, len(candidateList.Candidates))
	for i, c := range candidateList.Candidates {
		candidates[i] = CandidateNode{
			Name:                c.NodeName,
			Score:               c.Score,
			AdoptionProbability: c.Probability,
		}
	}

	klog.V(4).InfoS("ParSync selected candidates",
		"pod", klog.KObj(pod),
		"primary", candidates[0].Name,
		"count", len(candidates))

	return ScheduleResult{
		SuggestedHost:  candidates[0].Name,
		CandidateNodes: candidates,
		EvaluatedNodes: len(priorityList) + len(diagnosis.NodeToStatusMap),
		FeasibleNodes:  len(priorityList),
	}, nil
}

// selectCandidatesDefault 是原有的候选选择逻辑（不依赖多候选 / ParSync）。
// 当 enableMultiCandidate=false 时使用此路径：选择得分最高的单节点。
func (sched *Scheduler) selectCandidatesDefault(
	pod *v1.Pod,
	priorityList framework.NodeScoreList,
	diagnosis framework.Diagnosis,
) (ScheduleResult, error) {
	if len(priorityList) == 0 {
		return ScheduleResult{}, fmt.Errorf("empty priorityList")
	}

	// 选择得分最高的节点
	host, err := selectHost(priorityList)
	if err != nil {
		return ScheduleResult{}, err
	}

	return ScheduleResult{
		SuggestedHost: host,
		CandidateNodes: []CandidateNode{
			{Name: host, Score: getNodeScore(priorityList, host)},
		},
		EvaluatedNodes: len(priorityList) + len(diagnosis.NodeToStatusMap),
		FeasibleNodes:  len(priorityList),
	}, nil
}

// getNodeScore 从 NodeScoreList 中获取指定节点的得分
func getNodeScore(list framework.NodeScoreList, nodeName string) int64 {
	for _, ns := range list {
		if ns.Name == nodeName {
			return ns.Score
		}
	}
	return 0
}

// recordBindingSuccess 记录绑定成功到 statsCache
func (sched *Scheduler) recordBindingSuccess(nodeName string, rank int) {
	if sched.statsCache == nil {
		return
	}
	sched.statsCache.UpdateResult(libtypes.BindingResult{
		NodeName:  nodeName,
		Rank:      rank,
		Success:   true,
		Timestamp: time.Now(),
	})
}

// recordBindingConflict 记录绑定冲突到 statsCache
func (sched *Scheduler) recordBindingConflict(nodeName string) {
	if sched.statsCache == nil {
		return
	}
	sched.statsCache.UpdateResult(libtypes.BindingResult{
		NodeName:  nodeName,
		Rank:      -1,
		Success:   false,
		Timestamp: time.Now(),
	})
}

// reportBindingResult 向 ParSync 上报绑定结果。
// rank: 0=首选, 1=备选1, ..., -1=全部失败
func (sched *Scheduler) reportBindingResult(pod *v1.Pod, nodeName string, rank int, success bool, attemptCount int) {
	if !sched.enableMultiCandidate || sched.parSyncClient == nil {
		return
	}

	partitionID := sched.getNodePartitionID(nodeName)

	result := libtypes.BindingResult{
		PodKey:       fmt.Sprintf("%s/%s", pod.Namespace, pod.Name),
		NodeName:     nodeName,
		Rank:         rank,
		Success:      success,
		Timestamp:    time.Now(),
		SchedulerID:  sched.parSyncClient.GetSchedulerID(),
		PartitionID:  partitionID,
		AttemptCount: attemptCount,
	}

	sched.parSyncClient.ReportBindingResult(result)

	klog.V(5).InfoS("Reported binding result to ParSync",
		"pod", klog.KObj(pod),
		"node", nodeName,
		"rank", rank,
		"success", success)
}

// getNodePartitionID 获取节点所属的分区 ID
func (sched *Scheduler) getNodePartitionID(nodeName string) int {
	if sched.parSyncClient == nil {
		return -1
	}

	pm := sched.parSyncClient.GetPartitionManager()
	if pm == nil {
		return -1
	}

	return pm.GetPartitionID(nodeName)
}

// syncPartitionState 从 K8s 缓存同步节点状态到 scheduler-lib 的分区状态。
// 由 ParSyncClient 的 SyncExecutor 定期调用。
func (sched *Scheduler) syncPartitionState(ctx context.Context, partitionID int) error {
	parSyncClient := sched.parSyncClient
	if parSyncClient == nil {
		return fmt.Errorf("parSyncClient is nil")
	}

	pm := parSyncClient.GetPartitionManager()
	ps := parSyncClient.GetPartitionState()
	if pm == nil || ps == nil {
		return fmt.Errorf("partition manager or state is nil")
	}

	// 获取该分区的所有节点名称
	partitionNodes := pm.GetPartitionNodes(partitionID)
	if len(partitionNodes) == 0 {
		klog.V(5).InfoS("No nodes in partition", "partitionID", partitionID)
		return nil
	}

	// 从快照中获取节点信息并构建 NodeData
	nodeDataMap := make(map[string]*libparsync.NodeData)
	for _, nodeName := range partitionNodes {
		nodeInfo, err := sched.nodeInfoSnapshot.Get(nodeName)
		if err != nil {
			klog.V(5).InfoS("Node not found in snapshot", "node", nodeName, "err", err)
			continue
		}

		nd := buildNodeDataFromNodeInfo(nodeName, partitionID, nodeInfo)
		nodeDataMap[nodeName] = nd
	}

	// 更新分区状态
	ps.UpdatePartition(partitionID, nodeDataMap)

	klog.V(5).InfoS("Synced partition state",
		"partitionID", partitionID,
		"nodeCount", len(nodeDataMap))

	return nil
}

// buildNodeDataFromNodeInfo 将 K8s NodeInfo 转换为 scheduler-lib 的 NodeData
func buildNodeDataFromNodeInfo(
	nodeName string,
	partitionID int,
	nodeInfo *framework.NodeInfo,
) *libparsync.NodeData {
	nd := &libparsync.NodeData{
		Name:           nodeName,
		PartitionID:    partitionID,
		LastUpdateTime: time.Now(),
		Allocatable:    make(map[string]int64),
		Allocated:      make(map[string]int64),
		PodAllocations: make(map[string]*libparsync.PodAllocation),
		Ready:          true,
		Cordoned:       false,
		Labels:         make(map[string]string),
	}

	node := nodeInfo.Node()
	if node != nil {
		// 标签
		for k, v := range node.Labels {
			nd.Labels[k] = v
		}

		// 检查节点是否可调度
		nd.Cordoned = node.Spec.Unschedulable

		// 检查节点是否 Ready
		for _, cond := range node.Status.Conditions {
			if cond.Type == v1.NodeReady {
				nd.Ready = cond.Status == v1.ConditionTrue
				break
			}
		}

		// 资源 Allocatable
		for resName, quantity := range node.Status.Allocatable {
			nd.Allocatable[string(resName)] = quantity.MilliValue()
		}
	}

	// 从 Pod 信息获取已分配资源
	for _, podInfo := range nodeInfo.Pods {
		if podInfo.Pod == nil {
			continue
		}
		p := podInfo.Pod
		podKey := fmt.Sprintf("%s/%s", p.Namespace, p.Name)
		podReq := make(map[string]int64)
		for _, c := range p.Spec.Containers {
			for resName, quantity := range c.Resources.Requests {
				podReq[string(resName)] += quantity.MilliValue()
			}
		}

		nd.PodAllocations[podKey] = &libparsync.PodAllocation{
			PodKey:     podKey,
			Requests:   podReq,
			AssignedAt: p.CreationTimestamp.Time,
		}

		// 累加已分配资源
		for resName, val := range podReq {
			nd.Allocated[resName] += val
		}
	}

	return nd
}

// ensureNodesInPartitionManager 确保快照中的节点都已注册到分区管理器
func (sched *Scheduler) ensureNodesInPartitionManager() {
	if sched.parSyncClient == nil {
		return
	}

	pm := sched.parSyncClient.GetPartitionManager()
	if pm == nil {
		return
	}

	allNodes, err := sched.nodeInfoSnapshot.NodeInfos().List()
	if err != nil {
		klog.V(4).InfoS("Failed to list nodes for partition assignment", "err", err)
		return
	}

	for _, nodeInfo := range allNodes {
		nodeName := nodeInfo.Node().Name
		// AssignNode 是幂等的，已分配的节点不会被重新分配
		pm.AssignNode(nodeName)
	}
}
