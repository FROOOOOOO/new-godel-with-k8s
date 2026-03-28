package parasched

import (
	"context"
	"fmt"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	schedulingv1 "github.com/frooooooo/para-sched-api/apis/v1"
	clientset "github.com/frooooooo/para-sched-api/generated/clientset/versioned"
	libstats "github.com/frooooooo/scheduler-lib/stats"
	libtypes "github.com/frooooooo/scheduler-lib/types"
)

// StatsReporter 统计上报器
type StatsReporter struct {
	mu sync.RWMutex

	schedulerName string
	client        clientset.Interface

	// 本地统计缓存
	statsCache *libstats.AdoptionStatsCache

	// 同步执行器（获取同步统计）
	syncExecutor *SyncExecutor

	// 上报间隔
	reportInterval time.Duration

	// 控制
	stopCh chan struct{}
}

// NewStatsReporter 创建统计上报器
func NewStatsReporter(
	schedulerName string,
	client clientset.Interface,
	statsCache *libstats.AdoptionStatsCache,
	syncExecutor *SyncExecutor,
	reportInterval time.Duration,
) *StatsReporter {

	return &StatsReporter{
		schedulerName:  schedulerName,
		client:         client,
		statsCache:     statsCache,
		syncExecutor:   syncExecutor,
		reportInterval: reportInterval,
		stopCh:         make(chan struct{}),
	}
}

// Start 启动上报器
func (r *StatsReporter) Start(ctx context.Context) {
	go r.runReportLoop(ctx)
}

// Stop 停止上报器
func (r *StatsReporter) Stop() {
	close(r.stopCh)
}

// runReportLoop 上报循环
func (r *StatsReporter) runReportLoop(ctx context.Context) {
	ticker := time.NewTicker(r.reportInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			if err := r.report(ctx); err != nil {
				klog.V(4).ErrorS(err, "Failed to report stats")
			}
		}
	}
}

// report 执行上报
func (r *StatsReporter) report(ctx context.Context) error {
	// 构建状态
	status := r.buildStatus()

	// 更新 SchedulerAssignment 状态
	assignment, err := r.client.SchedulingV1().SchedulerAssignments().Get(
		ctx, r.schedulerName, metav1.GetOptions{})
	if err != nil {
		return err
	}

	assignment = assignment.DeepCopy()
	assignment.Status = *status

	_, err = r.client.SchedulingV1().SchedulerAssignments().UpdateStatus(
		ctx, assignment, metav1.UpdateOptions{})

	return err
}

// buildStatus 构建状态
func (r *StatsReporter) buildStatus() *schedulingv1.SchedulerAssignmentStatus {
	now := metav1.Now()

	status := &schedulingv1.SchedulerAssignmentStatus{
		Phase:         schedulingv1.SchedulerPhaseRunning,
		LastHeartbeat: &now,
	}

	// 添加分区同步状态
	syncStats := r.syncExecutor.GetSyncStats()
	status.PartitionSyncStatus = make([]schedulingv1.PartitionSyncStatusItem, 0, len(syncStats))

	for partitionID, stats := range syncStats {
		var lastSyncTime *metav1.Time
		if !stats.LastSyncTime.IsZero() {
			t := metav1.NewTime(stats.LastSyncTime)
			lastSyncTime = &t
		}

		status.PartitionSyncStatus = append(status.PartitionSyncStatus,
			schedulingv1.PartitionSyncStatusItem{
				PartitionID:      int(partitionID),
				LastSyncTime:     lastSyncTime,
				SyncGeneration:   stats.SyncCount,
				StalenessSeconds: fmt.Sprintf("%.2f", time.Since(stats.LastSyncTime).Seconds()),
				SyncSuccessCount: stats.SuccessCount,
				SyncFailureCount: stats.FailureCount,
			})
	}

	// 添加绑定统计
	if r.statsCache != nil {
		adoptionStats := r.statsCache.GetStats()
		status.BindingStats = &schedulingv1.BindingStatsStatus{
			TotalBindings:      adoptionStats.TotalBindings,
			SuccessCount:       adoptionStats.SuccessCount,
			FailureCount:       adoptionStats.FailureCount,
			RankAdoptionCounts: adoptionStats.RankDistribution,
			AvgAttempts:        fmt.Sprintf("%.2f", adoptionStats.AvgAttempts),
			ConflictRate:       fmt.Sprintf("%.2f", adoptionStats.ConflictRate),
			LastUpdateTime:     &now,
		}
	}

	return status
}

// ReportBindingResult 上报单次绑定结果
func (r *StatsReporter) ReportBindingResult(result libtypes.BindingResult) {
	if r.statsCache != nil {
		r.statsCache.UpdateResult(result)
	}
}
