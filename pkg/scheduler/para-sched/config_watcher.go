package parasched

import (
	"context"
	"fmt"
	"sync"
	"time"

	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	schedulingv1 "github.com/frooooooo/para-sched-api/apis/v1"
	informers "github.com/frooooooo/para-sched-api/generated/informers/externalversions"
	listers "github.com/frooooooo/para-sched-api/generated/listers/apis/v1"
)

// ConfigUpdateCallback 配置更新回调
type ConfigUpdateCallback func(config *SchedulerConfig)

// SchedulerConfig 调度器配置（解析后的）
type SchedulerConfig struct {
	SchedulerName        string
	SchedulerID          int
	AssignedPartitions   []int
	SyncSlots            []SyncSlot
	ParSyncConfig        ParSyncSettings
	MultiCandidateConfig MultiCandidateSettings
	ConfigGeneration     int64
}

// SyncSlot 同步槽位
type SyncSlot struct {
	SlotIndex    int
	PartitionID  int
	OffsetMillis int64
}

// ParSyncSettings ParSync 设置
type ParSyncSettings struct {
	NumPartitions      int
	SyncPeriod         time.Duration
	StalenessTolerance time.Duration
	EnableEventDriven  bool
	GlobalClockBase    int64
}

// MultiCandidateSettings 多候选设置
type MultiCandidateSettings struct {
	DefaultK                 int
	MinCandidates            int
	MaxCandidates            int
	ScoreThreshold           float64
	EnableProbabilityRanking bool
	EnableDynamicK           bool
	HighPriorityExtraK       int
	SelectionStrategy        string
}

// ConfigWatcher 配置监听器
type ConfigWatcher struct {
	mu sync.RWMutex

	schedulerName string

	// Lister
	assignmentLister listers.SchedulerAssignmentLister
	configLister     listers.ParSyncConfigLister

	// 当前配置
	currentConfig *SchedulerConfig

	// 回调
	callbacks []ConfigUpdateCallback

	// Informer synced
	informerSynced []cache.InformerSynced
}

// NewConfigWatcher 创建配置监听器
func NewConfigWatcher(
	schedulerName string,
	informerFactory informers.SharedInformerFactory,
) *ConfigWatcher {

	w := &ConfigWatcher{
		schedulerName:    schedulerName,
		assignmentLister: informerFactory.Scheduling().V1().SchedulerAssignments().Lister(),
		configLister:     informerFactory.Scheduling().V1().ParSyncConfigs().Lister(),
		callbacks:        make([]ConfigUpdateCallback, 0),
	}

	// 设置 SchedulerAssignment Informer 事件处理
	saInformer := informerFactory.Scheduling().V1().SchedulerAssignments().Informer()
	saInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.onAssignmentAdd,
		UpdateFunc: w.onAssignmentUpdate,
		DeleteFunc: w.onAssignmentDelete,
	})

	// 设置 ParSyncConfig Informer 事件处理
	pcInformer := informerFactory.Scheduling().V1().ParSyncConfigs().Informer()
	pcInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			w.onParSyncConfigChange()
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			w.onParSyncConfigChange()
		},
	})

	w.informerSynced = []cache.InformerSynced{
		saInformer.HasSynced,
		pcInformer.HasSynced,
	}

	return w
}

// Start 启动监听器
func (w *ConfigWatcher) Start(ctx context.Context) error {
	// 等待 Informer 同步
	if !cache.WaitForCacheSync(ctx.Done(), w.informerSynced...) {
		return fmt.Errorf("failed to sync informer caches")
	}

	// 尝试加载初始配置
	w.loadInitialConfig()

	return nil
}

// RegisterCallback 注册配置更新回调
func (w *ConfigWatcher) RegisterCallback(callback ConfigUpdateCallback) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.callbacks = append(w.callbacks, callback)
}

// GetCurrentConfig 获取当前配置
func (w *ConfigWatcher) GetCurrentConfig() *SchedulerConfig {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.currentConfig
}

// loadInitialConfig 加载初始配置
func (w *ConfigWatcher) loadInitialConfig() {
	assignment, err := w.assignmentLister.Get(w.schedulerName)
	if err != nil {
		klog.V(4).InfoS("No initial assignment found", "scheduler", w.schedulerName)
		return
	}

	w.processAssignment(assignment)
}

// processAssignment 处理分配更新
func (w *ConfigWatcher) processAssignment(assignment *schedulingv1.SchedulerAssignment) {
	if assignment.Spec.SchedulerName != w.schedulerName {
		return
	}

	w.mu.Lock()

	// 检查版本
	if w.currentConfig != nil && assignment.Spec.ConfigGeneration <= w.currentConfig.ConfigGeneration {
		w.mu.Unlock()
		return
	}

	// 解析配置
	config := w.parseAssignment(assignment)
	w.currentConfig = config

	// 获取回调列表
	callbacks := make([]ConfigUpdateCallback, len(w.callbacks))
	copy(callbacks, w.callbacks)

	w.mu.Unlock()

	klog.InfoS("Config updated",
		"scheduler", w.schedulerName,
		"generation", config.ConfigGeneration,
		"partitions", len(config.AssignedPartitions))

	// 触发回调
	for _, callback := range callbacks {
		callback(config)
	}
}

// parseAssignment 解析分配
func (w *ConfigWatcher) parseAssignment(assignment *schedulingv1.SchedulerAssignment) *SchedulerConfig {
	spec := &assignment.Spec

	// 解析分区
	partitions := make([]int, len(spec.AssignedPartitions))
	copy(partitions, spec.AssignedPartitions)

	// 解析同步槽位
	slots := make([]SyncSlot, len(spec.SyncSlots))
	for i, s := range spec.SyncSlots {
		slots[i] = SyncSlot{
			SlotIndex:    s.SlotIndex,
			PartitionID:  s.PartitionID,
			OffsetMillis: s.OffsetMillis,
		}
	}

	// 解析 ParSync 配置
	var parSyncSettings ParSyncSettings
	if spec.ParSyncConfig.Inline != nil {
		inline := spec.ParSyncConfig.Inline
		parSyncSettings = ParSyncSettings{
			NumPartitions:      inline.NumPartitions,
			SyncPeriod:         inline.SyncPeriod.Duration,
			StalenessTolerance: inline.StalenessTolerance.Duration,
			EnableEventDriven:  inline.EnableEventDriven,
		}
	}

	// 解析多候选配置
	var mcSettings MultiCandidateSettings
	if spec.MultiCandidateConfig != nil {
		mc := spec.MultiCandidateConfig
		mcSettings = MultiCandidateSettings{
			DefaultK:                 mc.DefaultK,
			MinCandidates:            mc.MinCandidates,
			MaxCandidates:            mc.MaxCandidates,
			ScoreThreshold:           float64(mc.ScoreThreshold) / 100.0,
			EnableProbabilityRanking: mc.EnableProbabilityRanking,
			EnableDynamicK:           mc.EnableDynamicK,
			HighPriorityExtraK:       mc.HighPriorityExtraK,
			SelectionStrategy:        mc.SelectionStrategy,
		}
	}

	return &SchedulerConfig{
		SchedulerName:        spec.SchedulerName,
		SchedulerID:          spec.SchedulerID,
		AssignedPartitions:   partitions,
		SyncSlots:            slots,
		ParSyncConfig:        parSyncSettings,
		MultiCandidateConfig: mcSettings,
		ConfigGeneration:     spec.ConfigGeneration,
	}
}

// Informer 事件处理
func (w *ConfigWatcher) onAssignmentAdd(obj interface{}) {
	assignment := obj.(*schedulingv1.SchedulerAssignment)
	w.processAssignment(assignment)
}

func (w *ConfigWatcher) onAssignmentUpdate(oldObj, newObj interface{}) {
	assignment := newObj.(*schedulingv1.SchedulerAssignment)
	w.processAssignment(assignment)
}

// onParSyncConfigChange 全局 ParSyncConfig 变更时重新加载当前 assignment 配置
func (w *ConfigWatcher) onParSyncConfigChange() {
	klog.V(4).InfoS("ParSyncConfig changed, reloading assignment", "scheduler", w.schedulerName)
	w.loadInitialConfig()
}

func (w *ConfigWatcher) onAssignmentDelete(obj interface{}) {
	assignment := obj.(*schedulingv1.SchedulerAssignment)
	if assignment.Spec.SchedulerName == w.schedulerName {
		klog.Warningf("Scheduler assignment deleted: %s", w.schedulerName)
		w.mu.Lock()
		w.currentConfig = nil
		w.mu.Unlock()
	}
}
