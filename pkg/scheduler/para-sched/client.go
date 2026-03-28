package parasched

import (
	"context"
	"fmt"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	schedulingv1 "github.com/frooooooo/para-sched-api/apis/v1"
	clientset "github.com/frooooooo/para-sched-api/generated/clientset/versioned"
	informers "github.com/frooooooo/para-sched-api/generated/informers/externalversions"

	libmulticandidate "github.com/frooooooo/scheduler-lib/multicandidate"
	libparsync "github.com/frooooooo/scheduler-lib/parsync"
	libstats "github.com/frooooooo/scheduler-lib/stats"
	libtypes "github.com/frooooooo/scheduler-lib/types"
)

// ClientConfig 客户端配置
type ClientConfig struct {
	SchedulerName     string
	HeartbeatInterval time.Duration
	ReportInterval    time.Duration

	// 正交特性开关
	EnableMultiCandidate bool // 启用多候选选择（可独立于 ParSync）
	EnableParSync        bool // 启用分区同步（可独立于多候选）

	// 多候选详细配置
	MultiCandidateConfig MultiCandidateDetailConfig
}

// MultiCandidateDetailConfig 多候选详细参数（从 CLI/配置文件传入）
type MultiCandidateDetailConfig struct {
	DefaultK                 int
	MinCandidates            int
	MaxCandidates            int
	ScoreThreshold           int     // 0-100, will be converted to 0.0-1.0
	MinScoreDiff             int     // 相邻候选节点最小分差，同质集群设为 0 以禁用过滤
	EnableProbabilityRanking bool
	EnableDynamicK           bool
	HighPriorityExtraK       int
	SelectionStrategy        string
}

// ParSyncClient 调度器端 ParSync 客户端
type ParSyncClient struct {
	mu sync.RWMutex

	config ClientConfig
	client clientset.Interface

	// 组件
	configWatcher *ConfigWatcher
	syncExecutor  *SyncExecutor
	statsReporter *StatsReporter

	// scheduler-lib 组件
	partitionManager  *libparsync.PartitionManager
	partitionState    *libparsync.PartitionState
	candidateSelector *libmulticandidate.CandidateSelector
	statsCache        *libstats.AdoptionStatsCache

	// 当前配置
	currentConfig *SchedulerConfig

	// 同步回调（由外部提供，执行实际的状态同步）
	stateSyncFunc func(ctx context.Context, partitionID int) error

	// 控制
	stopCh chan struct{}
}

// NewParSyncClient 创建客户端
func NewParSyncClient(
	config ClientConfig,
	client clientset.Interface,
	informerFactory informers.SharedInformerFactory,
) *ParSyncClient {

	c := &ParSyncClient{
		config: config,
		client: client,
		stopCh: make(chan struct{}),
	}

	// 创建配置监听器
	c.configWatcher = NewConfigWatcher(config.SchedulerName, informerFactory)
	c.configWatcher.RegisterCallback(c.onConfigUpdate)

	return c
}

// NewLocalOnlyClient 创建仅本地模式的客户端（不依赖 CRD，仅本地 CandidateSelector + StatsCache）。
// 用于 EnableMultiCandidate=true, EnableParSync=false 的场景。
func NewLocalOnlyClient(config ClientConfig) *ParSyncClient {
	c := &ParSyncClient{
		config: config,
		stopCh: make(chan struct{}),
	}

	// 使用 CLI 配置初始化本地组件
	mc := config.MultiCandidateConfig
	statsConfig := libstats.DefaultStatsConfig()
	if mc.MaxCandidates > 0 {
		statsConfig.MaxCandidates = mc.MaxCandidates
	}
	c.statsCache = libstats.NewAdoptionStatsCache(statsConfig)

	selectorConfig := buildSelectorConfig(mc)
	c.candidateSelector, _ = libmulticandidate.NewCandidateSelector(
		selectorConfig,
		libmulticandidate.WithStatsProvider(c.statsCache),
	)

	return c
}

// buildSelectorConfig 从 MultiCandidateDetailConfig 构建 CandidateSelector 配置。
// 零值字段使用 scheduler-lib 的默认值。
func buildSelectorConfig(mc MultiCandidateDetailConfig) *libmulticandidate.Config {
	cfg := libmulticandidate.DefaultConfig()
	if mc.DefaultK > 0 {
		cfg.DefaultK = mc.DefaultK
	}
	if mc.MinCandidates > 0 {
		cfg.MinCandidates = mc.MinCandidates
	}
	if mc.MaxCandidates > 0 {
		cfg.MaxCandidates = mc.MaxCandidates
	}
	if mc.ScoreThreshold > 0 {
		cfg.ScoreThreshold = float64(mc.ScoreThreshold) / 100.0
	}
	// MinScoreDiff: -1 means "use default", >= 0 means explicit (0 disables the filter)
	if mc.MinScoreDiff >= 0 {
		cfg.MinScoreDiff = int64(mc.MinScoreDiff)
	}
	cfg.EnableProbability = mc.EnableProbabilityRanking
	cfg.EnableDynamicK = mc.EnableDynamicK
	if mc.HighPriorityExtraK > 0 {
		cfg.HighPriorityExtraK = mc.HighPriorityExtraK
	}
	return cfg
}

// SetStateSyncFunc 设置状态同步函数
func (c *ParSyncClient) SetStateSyncFunc(fn func(ctx context.Context, partitionID int) error) {
	c.stateSyncFunc = fn
}

// Start 启动客户端
func (c *ParSyncClient) Start(ctx context.Context) error {
	klog.InfoS("Starting ParSync client", "scheduler", c.config.SchedulerName)

	// 启动配置监听
	if err := c.configWatcher.Start(ctx); err != nil {
		return fmt.Errorf("failed to start config watcher: %w", err)
	}

	// 注册到 Dispatcher
	if err := c.register(ctx); err != nil {
		return fmt.Errorf("failed to register: %w", err)
	}

	// 等待初始配置
	klog.Info("Waiting for initial configuration...")

	// 等待配置就绪
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	timeout := time.After(30 * time.Second)
	for {
		select {
		case <-timeout:
			return fmt.Errorf("timeout waiting for configuration")
		case <-ticker.C:
			if c.configWatcher.GetCurrentConfig() != nil {
				klog.Info("Configuration received, client started")
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// register 注册到 Dispatcher
func (c *ParSyncClient) register(ctx context.Context) error {
	// 创建初始的 SchedulerAssignment
	assignment := &schedulingv1.SchedulerAssignment{
		ObjectMeta: metav1.ObjectMeta{
			Name: c.config.SchedulerName,
		},
		Spec: schedulingv1.SchedulerAssignmentSpec{
			SchedulerName: c.config.SchedulerName,
		},
		Status: schedulingv1.SchedulerAssignmentStatus{
			Phase:         schedulingv1.SchedulerPhasePending,
			LastHeartbeat: &metav1.Time{Time: time.Now()},
		},
	}

	_, err := c.client.SchedulingV1().SchedulerAssignments().Create(
		ctx, assignment, metav1.CreateOptions{})

	if err != nil && !errors.IsAlreadyExists(err) {
		return err
	}

	return nil
}

// onConfigUpdate 配置更新回调
func (c *ParSyncClient) onConfigUpdate(config *SchedulerConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()

	klog.InfoS("Applying new configuration",
		"scheduler", config.SchedulerName,
		"generation", config.ConfigGeneration)

	c.currentConfig = config

	// 初始化或更新 scheduler-lib 组件
	c.initializeComponents(config)

	// 应用同步配置
	if c.syncExecutor != nil {
		c.syncExecutor.ApplyConfig(config)
	}

	// 更新候选选择器配置
	if c.candidateSelector != nil {
		mcConfig := &libmulticandidate.Config{
			DefaultK:           config.MultiCandidateConfig.DefaultK,
			MinCandidates:      config.MultiCandidateConfig.MinCandidates,
			MaxCandidates:      config.MultiCandidateConfig.MaxCandidates,
			ScoreThreshold:     config.MultiCandidateConfig.ScoreThreshold,
			EnableProbability:  config.MultiCandidateConfig.EnableProbabilityRanking,
			EnableDynamicK:     config.MultiCandidateConfig.EnableDynamicK,
			HighPriorityExtraK: config.MultiCandidateConfig.HighPriorityExtraK,
		}
		c.candidateSelector.UpdateConfig(mcConfig)
	}
}

// initializeComponents 初始化组件（根据正交特性开关决定初始化哪些组件）
func (c *ParSyncClient) initializeComponents(config *SchedulerConfig) {
	// 统计缓存（多候选和 ParSync 都可能用到）
	if c.statsCache == nil {
		statsConfig := libstats.DefaultStatsConfig()
		if config.MultiCandidateConfig.MaxCandidates > 0 {
			statsConfig.MaxCandidates = config.MultiCandidateConfig.MaxCandidates
		}
		c.statsCache = libstats.NewAdoptionStatsCache(statsConfig)
	}

	// ---- ParSync 组件（仅 EnableParSync 时初始化）----
	if c.config.EnableParSync {
		// 分区管理器
		if c.partitionManager == nil {
			c.partitionManager = libparsync.NewPartitionManager(config.ParSyncConfig.NumPartitions)
		}

		// 分区状态
		if c.partitionState == nil {
			c.partitionState = libparsync.NewPartitionState(
				config.ParSyncConfig.NumPartitions,
				config.ParSyncConfig.SyncPeriod,
			)
		}

		// 同步执行器
		if c.syncExecutor == nil {
			c.syncExecutor = NewSyncExecutor(
				c.partitionManager,
				c.doPartitionSync,
			)
		}

		// 统计上报器（需要 CRD 客户端）
		if c.statsReporter == nil && c.client != nil {
			c.statsReporter = NewStatsReporter(
				c.config.SchedulerName,
				c.client,
				c.statsCache,
				c.syncExecutor,
				c.config.ReportInterval,
			)
			go c.statsReporter.Start(context.Background())
		}
	}

	// ---- 多候选组件（仅 EnableMultiCandidate 时初始化）----
	if c.config.EnableMultiCandidate && c.candidateSelector == nil {
		selectorConfig := &libmulticandidate.Config{
			DefaultK:           config.MultiCandidateConfig.DefaultK,
			MinCandidates:      config.MultiCandidateConfig.MinCandidates,
			MaxCandidates:      config.MultiCandidateConfig.MaxCandidates,
			ScoreThreshold:     config.MultiCandidateConfig.ScoreThreshold,
			EnableProbability:  config.MultiCandidateConfig.EnableProbabilityRanking,
			EnableDynamicK:     config.MultiCandidateConfig.EnableDynamicK,
			HighPriorityExtraK: config.MultiCandidateConfig.HighPriorityExtraK,
		}

		// 构建 SelectorOption 列表
		opts := []libmulticandidate.SelectorOption{
			libmulticandidate.WithStatsProvider(c.statsCache),
		}
		// 如果 ParSync 也启用了，注入分区信息增强候选选择
		if c.config.EnableParSync && c.partitionState != nil && c.partitionManager != nil {
			adapter := &partitionStateAdapter{
				manager: c.partitionManager,
				state:   c.partitionState,
				client:  c,
			}
			opts = append(opts, libmulticandidate.WithPartitionProvider(adapter))
		}

		c.candidateSelector, _ = libmulticandidate.NewCandidateSelector(selectorConfig, opts...)
	}
}

// doPartitionSync 执行分区同步
func (c *ParSyncClient) doPartitionSync(partitionID int) error {
	if c.stateSyncFunc != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return c.stateSyncFunc(ctx, partitionID)
	}
	return nil
}

// Stop 停止客户端
func (c *ParSyncClient) Stop() {
	close(c.stopCh)

	if c.syncExecutor != nil {
		c.syncExecutor.Stop()
	}
	if c.statsReporter != nil {
		c.statsReporter.Stop()
	}
}

// ============ PartitionStateProvider 适配器 ============

// partitionStateAdapter 组合 PartitionManager + PartitionState 实现 PartitionStateProvider 接口
type partitionStateAdapter struct {
	manager *libparsync.PartitionManager
	state   *libparsync.PartitionState
	client  *ParSyncClient // 用于获取 fresh partitions
}

func (a *partitionStateAdapter) GetPartitionID(nodeName string) int {
	return a.manager.GetPartitionID(nodeName)
}

func (a *partitionStateAdapter) GetPartitionStaleness(partitionID int) time.Duration {
	return a.state.GetPartitionStaleness(partitionID)
}

func (a *partitionStateAdapter) GetFreshPartitions() []int {
	return a.client.GetFreshPartitions()
}

func (a *partitionStateAdapter) GetPartitionInfo(partitionID int) *libtypes.PartitionInfo {
	return a.state.GetPartitionInfo(partitionID)
}

// ============ 调度器接口 ============

// GetCandidateSelector 获取候选选择器
func (c *ParSyncClient) GetCandidateSelector() *libmulticandidate.CandidateSelector {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.candidateSelector
}

// GetStatsCache 获取统计缓存
func (c *ParSyncClient) GetStatsCache() *libstats.AdoptionStatsCache {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.statsCache
}

// GetPartitionState 获取分区状态
func (c *ParSyncClient) GetPartitionState() *libparsync.PartitionState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.partitionState
}

// GetPartitionManager 获取分区管理器
func (c *ParSyncClient) GetPartitionManager() *libparsync.PartitionManager {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.partitionManager
}

// GetFreshPartitions 获取新鲜分区
func (c *ParSyncClient) GetFreshPartitions() []int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.currentConfig == nil {
		return nil
	}

	threshold := c.currentConfig.ParSyncConfig.StalenessTolerance
	return c.syncExecutor.GetFreshPartitions(threshold)
}

// ReportBindingResult 上报绑定结果
func (c *ParSyncClient) ReportBindingResult(result libtypes.BindingResult) {
	if c.statsReporter != nil {
		c.statsReporter.ReportBindingResult(result)
	}
}

// GetSchedulerID 获取调度器 ID
func (c *ParSyncClient) GetSchedulerID() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.currentConfig != nil {
		return c.currentConfig.SchedulerID
	}
	return -1
}

// IsReady 检查是否就绪
func (c *ParSyncClient) IsReady() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// 本地模式（无 CRD）：只要 candidateSelector 存在即就绪
	if !c.config.EnableParSync {
		return c.candidateSelector != nil
	}
	// ParSync 模式：需要配置 + 选择器都就绪
	return c.currentConfig != nil && c.candidateSelector != nil
}
