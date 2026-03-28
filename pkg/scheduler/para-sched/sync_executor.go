package parasched

import (
	"sync"
	"time"

	"k8s.io/klog/v2"

	libparsync "github.com/frooooooo/scheduler-lib/parsync"
)

// SyncCallback 同步回调
type SyncCallback func(partitionID int) error

// SyncExecutor 同步执行器
type SyncExecutor struct {
	mu sync.RWMutex

	// 配置
	config *SchedulerConfig

	// 分区管理
	partitionManager *libparsync.PartitionManager

	// 同步定时器
	slotTimers map[int]*time.Timer

	// 同步回调
	syncCallback SyncCallback

	// 统计
	syncStats map[int]*SyncStats

	// 控制
	stopCh chan struct{}
}

// SyncStats 同步统计
type SyncStats struct {
	PartitionID   int
	LastSyncTime  time.Time
	SyncCount     int64
	SuccessCount  int64
	FailureCount  int64
	AvgDuration   time.Duration
	totalDuration time.Duration
}

// NewSyncExecutor 创建同步执行器
func NewSyncExecutor(
	partitionManager *libparsync.PartitionManager,
	syncCallback SyncCallback,
) *SyncExecutor {
	return &SyncExecutor{
		partitionManager: partitionManager,
		slotTimers:       make(map[int]*time.Timer),
		syncCallback:     syncCallback,
		syncStats:        make(map[int]*SyncStats),
		stopCh:           make(chan struct{}),
	}
}

// ApplyConfig 应用新配置
func (e *SyncExecutor) ApplyConfig(config *SchedulerConfig) {
	e.mu.Lock()
	defer e.mu.Unlock()

	klog.InfoS("Applying sync config",
		"scheduler", config.SchedulerName,
		"partitions", len(config.AssignedPartitions),
		"syncPeriod", config.ParSyncConfig.SyncPeriod)

	// 停止旧的定时器
	e.stopAllTimers()

	// 保存配置
	e.config = config

	// 设置新的同步定时器
	e.setupSyncTimers()
}

// stopAllTimers 停止所有定时器
func (e *SyncExecutor) stopAllTimers() {
	for _, timer := range e.slotTimers {
		if timer != nil {
			timer.Stop()
		}
	}
	e.slotTimers = make(map[int]*time.Timer)
}

// setupSyncTimers 设置同步定时器
func (e *SyncExecutor) setupSyncTimers() {
	if e.config == nil {
		return
	}

	globalClockBase := time.Unix(0, e.config.ParSyncConfig.GlobalClockBase)
	syncPeriod := e.config.ParSyncConfig.SyncPeriod

	for _, slot := range e.config.SyncSlots {
		partitionID := slot.PartitionID
		offset := time.Duration(slot.OffsetMillis) * time.Millisecond

		// 初始化统计
		if e.syncStats[partitionID] == nil {
			e.syncStats[partitionID] = &SyncStats{PartitionID: partitionID}
		}

		// 计算下次同步时间
		now := time.Now()
		elapsed := now.Sub(globalClockBase)
		currentCycle := elapsed / syncPeriod
		cycleStart := globalClockBase.Add(currentCycle * syncPeriod)
		nextSyncTime := cycleStart.Add(offset)

		if nextSyncTime.Before(now) {
			nextSyncTime = nextSyncTime.Add(syncPeriod)
		}

		delay := nextSyncTime.Sub(now)

		klog.V(4).InfoS("Setting up sync timer",
			"partition", partitionID,
			"nextSync", nextSyncTime,
			"delay", delay)

		// 创建定时器
		timer := time.AfterFunc(delay, func() {
			e.executeSyncAndReschedule(partitionID, syncPeriod)
		})

		e.slotTimers[partitionID] = timer
	}
}

// executeSyncAndReschedule 执行同步并重新调度
func (e *SyncExecutor) executeSyncAndReschedule(partitionID int, period time.Duration) {
	startTime := time.Now()

	// 执行同步
	err := e.syncCallback(partitionID)

	duration := time.Since(startTime)

	// 更新统计
	e.mu.Lock()
	stats := e.syncStats[partitionID]
	if stats != nil {
		stats.SyncCount++
		stats.LastSyncTime = startTime
		stats.totalDuration += duration

		if err != nil {
			stats.FailureCount++
			klog.ErrorS(err, "Partition sync failed", "partition", partitionID)
		} else {
			stats.SuccessCount++
			klog.V(4).InfoS("Partition sync completed",
				"partition", partitionID,
				"duration", duration)
		}

		if stats.SyncCount > 0 {
			stats.AvgDuration = stats.totalDuration / time.Duration(stats.SyncCount)
		}
	}

	// 重新调度下次同步
	timer := time.AfterFunc(period, func() {
		e.executeSyncAndReschedule(partitionID, period)
	})
	e.slotTimers[partitionID] = timer

	e.mu.Unlock()
}

// GetSyncStats 获取同步统计
func (e *SyncExecutor) GetSyncStats() map[int]*SyncStats {
	e.mu.RLock()
	defer e.mu.RUnlock()

	result := make(map[int]*SyncStats)
	for k, v := range e.syncStats {
		statsCopy := *v
		result[k] = &statsCopy
	}
	return result
}

// Stop 停止执行器
func (e *SyncExecutor) Stop() {
	close(e.stopCh)

	e.mu.Lock()
	defer e.mu.Unlock()

	e.stopAllTimers()
}

// TriggerImmediateSync 触发立即同步
func (e *SyncExecutor) TriggerImmediateSync(partitionID int) error {
	return e.syncCallback(partitionID)
}

// GetFreshPartitions 获取当前新鲜的分区
func (e *SyncExecutor) GetFreshPartitions(freshnessThreshold time.Duration) []int {
	e.mu.RLock()
	defer e.mu.RUnlock()

	result := make([]int, 0)
	now := time.Now()

	for partitionID, stats := range e.syncStats {
		if now.Sub(stats.LastSyncTime) < freshnessThreshold {
			result = append(result, partitionID)
		}
	}

	return result
}
