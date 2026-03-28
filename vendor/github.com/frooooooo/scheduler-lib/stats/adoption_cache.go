package stats

import (
	"sync"
	"time"

	"github.com/frooooooo/scheduler-lib/types"
)

// AdoptionStatsCache 采纳统计缓存
type AdoptionStatsCache struct {
	mu sync.RWMutex

	// 配置
	config *StatsConfig

	// 全局统计：P[i] = 第 i 个候选被采纳的次数
	// P[n+1] = 全部失败的次数
	globalCounts []int64

	// 按分区统计
	partitionCounts map[int][]int64

	// 按节点统计（用于节点级别的概率调整）
	nodeStats map[string]*NodeAdoptionStats

	// 滑动窗口（用于计算近期成功率）
	globalWindow     *SlidingWindow
	partitionWindows map[int]*SlidingWindow

	// 概率计算器
	calculator *ProbabilityCalculator

	// 统计摘要
	summary *types.AdoptionStats

	// 更新时间
	lastUpdateTime time.Time
}

// StatsConfig 统计配置
type StatsConfig struct {
	// MaxCandidates 最大候选数（决定 counts 数组大小）
	MaxCandidates int

	// WindowSize 滑动窗口大小
	WindowSize int

	// EnableNodeStats 是否启用节点级统计
	EnableNodeStats bool

	// EnablePartitionStats 是否启用分区级统计
	EnablePartitionStats bool

	// DecayInterval 衰减间隔
	DecayInterval time.Duration

	// DecayFactor 衰减因子
	DecayFactor float64
}

// DefaultStatsConfig 默认配置
func DefaultStatsConfig() *StatsConfig {
	return &StatsConfig{
		MaxCandidates:        10,
		WindowSize:           1000,
		EnableNodeStats:      true,
		EnablePartitionStats: true,
		DecayInterval:        time.Minute,
		DecayFactor:          0.95,
	}
}

// NodeAdoptionStats 节点采纳统计
type NodeAdoptionStats struct {
	NodeName     string
	SuccessCount int64
	FailureCount int64
	LastSuccess  time.Time
	LastFailure  time.Time
	Window       *SlidingWindow
}

// NewAdoptionStatsCache 创建统计缓存
func NewAdoptionStatsCache(config *StatsConfig) *AdoptionStatsCache {
	if config == nil {
		config = DefaultStatsConfig()
	}

	// counts 数组大小 = MaxCandidates + 1 (最后一个是全部失败)
	countsSize := config.MaxCandidates + 1

	cache := &AdoptionStatsCache{
		config:           config,
		globalCounts:     make([]int64, countsSize),
		partitionCounts:  make(map[int][]int64),
		nodeStats:        make(map[string]*NodeAdoptionStats),
		globalWindow:     NewSlidingWindow(config.WindowSize),
		partitionWindows: make(map[int]*SlidingWindow),
		calculator:       NewProbabilityCalculator(),
		summary:          &types.AdoptionStats{RankDistribution: make([]int64, countsSize)},
		lastUpdateTime:   time.Now(),
	}

	return cache
}

// UpdateResult 更新绑定结果
func (c *AdoptionStatsCache) UpdateResult(result types.BindingResult) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 更新全局统计
	if result.Success {
		rank := result.Rank
		if rank >= 0 && rank < len(c.globalCounts)-1 {
			c.globalCounts[rank]++
		}
		c.globalWindow.Add(true)
		c.summary.SuccessCount++
	} else {
		// 全部失败，更新最后一个计数
		c.globalCounts[len(c.globalCounts)-1]++
		c.globalWindow.Add(false)
		c.summary.FailureCount++
	}
	c.summary.TotalBindings++

	// 2. 更新分区统计
	if c.config.EnablePartitionStats {
		c.updatePartitionStats(result)
	}

	// 3. 更新节点统计
	if c.config.EnableNodeStats && result.NodeName != "" {
		c.updateNodeStats(result)
	}

	// 4. 更新摘要
	c.updateSummary()

	c.lastUpdateTime = time.Now()
}

// updatePartitionStats 更新分区统计
func (c *AdoptionStatsCache) updatePartitionStats(result types.BindingResult) {
	partitionID := result.PartitionID

	// 确保分区计数数组存在
	if _, exists := c.partitionCounts[partitionID]; !exists {
		c.partitionCounts[partitionID] = make([]int64, len(c.globalCounts))
		c.partitionWindows[partitionID] = NewSlidingWindow(c.config.WindowSize / 4) // 超参数
	}

	counts := c.partitionCounts[partitionID]
	window := c.partitionWindows[partitionID]

	if result.Success {
		rank := result.Rank
		if rank >= 0 && rank < len(counts)-1 {
			counts[rank]++
		}
		window.Add(true)
	} else {
		counts[len(counts)-1]++
		window.Add(false)
	}
}

// updateNodeStats 更新节点统计
func (c *AdoptionStatsCache) updateNodeStats(result types.BindingResult) {
	nodeName := result.NodeName

	stats, exists := c.nodeStats[nodeName]
	if !exists {
		stats = &NodeAdoptionStats{
			NodeName: nodeName,
			Window:   NewSlidingWindow(100), // 超参数
		}
		c.nodeStats[nodeName] = stats
	}

	if result.Success {
		stats.SuccessCount++
		stats.LastSuccess = result.Timestamp
		stats.Window.Add(true)
	} else {
		stats.FailureCount++
		stats.LastFailure = result.Timestamp
		stats.Window.Add(false)
	}
}

// updateSummary 更新统计摘要
func (c *AdoptionStatsCache) updateSummary() {
	// 复制排名分布
	copy(c.summary.RankDistribution, c.globalCounts)

	// 计算平均尝试次数
	totalAttempts := int64(0)
	for rank, count := range c.globalCounts[:len(c.globalCounts)-1] {
		totalAttempts += int64(rank+1) * count
	}
	// 失败的按最大候选数计算
	totalAttempts += int64(c.config.MaxCandidates) * c.globalCounts[len(c.globalCounts)-1]

	if c.summary.TotalBindings > 0 {
		c.summary.AvgAttempts = float64(totalAttempts) / float64(c.summary.TotalBindings)
	}

	// 计算冲突率
	c.summary.ConflictRate = c.calculator.CalculateConflictRate(
		c.summary.SuccessCount, c.summary.FailureCount)
}

// GetAdoptionProbability 获取采纳概率
// 实现 types.AdoptionStatsProvider 接口
func (c *AdoptionStatsCache) GetAdoptionProbability(nodeName string, rank, partitionID int) float64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// 优先使用分区级统计
	if c.config.EnablePartitionStats {
		if counts, exists := c.partitionCounts[partitionID]; exists {
			prob := c.calculator.CalculateAdoptionProbability(counts, rank)

			// 结合节点级统计调整
			if c.config.EnableNodeStats {
				prob = c.adjustByNodeStats(prob, nodeName)
			}

			return prob
		}
	}

	// 回退到全局统计
	return c.calculator.CalculateAdoptionProbability(c.globalCounts, rank)
}

// adjustByNodeStats 根据节点统计调整概率
func (c *AdoptionStatsCache) adjustByNodeStats(baseProbability float64, nodeName string) float64 {
	stats, exists := c.nodeStats[nodeName]
	if !exists {
		return baseProbability
	}

	// 节点成功率
	nodeSuccessRate := stats.Window.SuccessRate()

	// 全局成功率
	globalSuccessRate := c.globalWindow.SuccessRate()

	if globalSuccessRate == 0 {
		return baseProbability
	}

	// 调整因子 = 节点成功率 / 全局成功率
	adjustFactor := nodeSuccessRate / globalSuccessRate

	// 限制调整范围 [0.5, 2.0]
	if adjustFactor < 0.5 {
		adjustFactor = 0.5
	} else if adjustFactor > 2.0 {
		adjustFactor = 2.0
	}

	adjusted := baseProbability * adjustFactor

	// 确保在 [0, 1] 范围内
	if adjusted > 1.0 {
		adjusted = 1.0
	}

	return adjusted
}

// GetUpdateProbability 获取本地状态更新概率
func (c *AdoptionStatsCache) GetUpdateProbability(rank, partitionID int) float64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var counts []int64

	if c.config.EnablePartitionStats {
		if partCounts, exists := c.partitionCounts[partitionID]; exists {
			counts = partCounts
		}
	}

	if counts == nil {
		counts = c.globalCounts
	}

	return c.calculator.CalculateUpdateProbability(counts, rank)
}

// GetStats 获取统计摘要
func (c *AdoptionStatsCache) GetStats() *types.AdoptionStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// 返回副本
	statsCopy := *c.summary
	statsCopy.RankDistribution = make([]int64, len(c.summary.RankDistribution))
	copy(statsCopy.RankDistribution, c.summary.RankDistribution)

	return &statsCopy
}

// GetGlobalCounts 获取全局计数（用于调试）
func (c *AdoptionStatsCache) GetGlobalCounts() []int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	counts := make([]int64, len(c.globalCounts))
	copy(counts, c.globalCounts)
	return counts
}

// GetPartitionCounts 获取分区计数
func (c *AdoptionStatsCache) GetPartitionCounts(partitionID int) []int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if counts, exists := c.partitionCounts[partitionID]; exists {
		result := make([]int64, len(counts))
		copy(result, counts)
		return result
	}
	return nil
}

// Reset 重置统计
func (c *AdoptionStatsCache) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i := range c.globalCounts {
		c.globalCounts[i] = 0
	}
	c.partitionCounts = make(map[int][]int64)
	c.nodeStats = make(map[string]*NodeAdoptionStats)
	c.globalWindow.Reset()
	c.partitionWindows = make(map[int]*SlidingWindow)
	c.summary = &types.AdoptionStats{RankDistribution: make([]int64, len(c.globalCounts))}
	c.lastUpdateTime = time.Now()
}

// Decay 执行衰减（定期调用）
func (c *AdoptionStatsCache) Decay() {
	c.mu.Lock()
	defer c.mu.Unlock()

	factor := c.config.DecayFactor

	// 衰减全局计数
	for i := range c.globalCounts {
		c.globalCounts[i] = int64(float64(c.globalCounts[i]) * factor)
	}

	// 衰减分区计数
	for _, counts := range c.partitionCounts {
		for i := range counts {
			counts[i] = int64(float64(counts[i]) * factor)
		}
	}

	// 衰减节点统计
	for _, stats := range c.nodeStats {
		stats.SuccessCount = int64(float64(stats.SuccessCount) * factor)
		stats.FailureCount = int64(float64(stats.FailureCount) * factor)
	}

	c.updateSummary()
}
