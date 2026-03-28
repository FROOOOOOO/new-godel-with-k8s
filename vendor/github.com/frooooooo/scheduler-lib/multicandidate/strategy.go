// scheduler-lib/multicandidate/strategy.go
package multicandidate

import (
	"math"
	"math/rand"
	"sort"

	"github.com/frooooooo/scheduler-lib/types"
)

const (
	QualityFirst   = "QualityFirst"
	LatencyFirst   = "LatencyFirst"
	WeightedRandom = "WeightedRandom"
	Adaptive       = "Adaptive"
)

// SelectionStrategy 选择策略接口
type SelectionStrategy interface {
	// Name 策略名称
	Name() string

	// Select 执行选择
	Select(candidates []types.CandidateNode, k int) []types.CandidateNode

	// Reorder 重排序候选
	Reorder(candidates []types.CandidateNode)
}

// === 质量优先策略 ===

// QualityFirstStrategy 质量优先策略
// 优先选择得分高的节点，兼顾概率
// probabilityWeight 概率权重（0-1），0表示完全忽略概率
type QualityFirstStrategy struct {
	probabilityWeight float64
}

func NewQualityFirstStrategy(probabilityWeight float64) *QualityFirstStrategy {
	return &QualityFirstStrategy{probabilityWeight: probabilityWeight}
}

func (s *QualityFirstStrategy) Name() string {
	return QualityFirst
}

func (s *QualityFirstStrategy) Select(candidates []types.CandidateNode, k int) []types.CandidateNode {
	if len(candidates) == 0 || k <= 0 {
		return nil
	}

	s.Reorder(candidates)

	if len(candidates) < k {
		return candidates
	}
	return candidates[:k]
}

func (s *QualityFirstStrategy) Reorder(candidates []types.CandidateNode) {
	// 计算综合得分
	type scoredCandidate struct {
		candidate     types.CandidateNode
		combinedScore float64
	}

	lenCandidates := len(candidates)

	scored := make([]scoredCandidate, lenCandidates)
	maxScore := float64(candidates[0].Score)

	for i, c := range candidates {
		// 归一化得分
		normalizedScore := float64(c.Score) / maxScore
		// 综合得分 = 得分 * (1-w) + 概率 * w
		// 原理：c.Probability 是采纳该候选或之后候选的概率（即冲突概率），
		// 如果冲突概率太高，得分会降低，从而在重排序后位次靠后
		combinedScore := normalizedScore*(1-s.probabilityWeight) + c.Probability*s.probabilityWeight
		scored[i] = scoredCandidate{candidate: c, combinedScore: combinedScore}
	}

	// 按综合得分排序
	sort.Slice(scored, func(i, j int) bool {
		return scored[i].combinedScore > scored[j].combinedScore
	})

	for i := range lenCandidates {
		candidates[i] = scored[i].candidate
		candidates[i].Rank = i
	}
}

// === 延迟优先策略 ===

// LatencyFirstStrategy 延迟优先策略
// 优先选择新鲜分区的节点，减少冲突
type LatencyFirstStrategy struct{}

func NewLatencyFirstStrategy() *LatencyFirstStrategy {
	return &LatencyFirstStrategy{}
}

func (s *LatencyFirstStrategy) Name() string {
	return LatencyFirst
}

func (s *LatencyFirstStrategy) Select(candidates []types.CandidateNode, k int) []types.CandidateNode {
	if len(candidates) == 0 || k <= 0 {
		return nil
	}

	s.Reorder(candidates)

	if len(candidates) < k {
		return candidates
	}
	return candidates[:k]
}

func (s *LatencyFirstStrategy) Reorder(candidates []types.CandidateNode) {
	sort.Slice(candidates, func(i, j int) bool {
		// 新鲜度优先，相同新鲜度按得分
		if math.Abs(candidates[i].Freshness-candidates[j].Freshness) > types.Epsilon {
			return candidates[i].Freshness > candidates[j].Freshness
		}
		return candidates[i].Score > candidates[j].Score
	})
}

// === 加权随机策略 ===

// WeightedRandomStrategy 加权随机策略
// 根据概率加权随机选择，分散调度压力
type WeightedRandomStrategy struct {
	rng *rand.Rand
}

func NewWeightedRandomStrategy(seed int64) *WeightedRandomStrategy {
	return &WeightedRandomStrategy{
		rng: rand.New(rand.NewSource(seed)),
	}
}

func (s *WeightedRandomStrategy) Name() string {
	return WeightedRandom
}

func (s *WeightedRandomStrategy) Select(candidates []types.CandidateNode, k int) []types.CandidateNode {
	if len(candidates) <= k {
		return candidates
	}

	// 复制候选列表
	pool := make([]types.CandidateNode, len(candidates))
	copy(pool, candidates)

	result := make([]types.CandidateNode, 0, k)

	for len(result) < k && len(pool) > 0 {
		// 计算权重总和
		totalWeight := 0.0
		for _, c := range pool {
			// 权重 = 得分 * (1 + 概率)
			totalWeight += float64(c.Score) * (1 + c.Probability)
		}

		// 加权随机选择
		r := s.rng.Float64() * totalWeight
		cumulative := 0.0
		selectedIdx := 0

		for i, c := range pool {
			cumulative += float64(c.Score) * (1 + c.Probability)
			if cumulative >= r {
				selectedIdx = i
				break
			}
		}

		// 添加选中的候选
		selected := pool[selectedIdx]
		selected.Rank = len(result)
		result = append(result, selected)

		// 从池中移除
		pool = append(pool[:selectedIdx], pool[selectedIdx+1:]...)
	}

	return result
}

func (s *WeightedRandomStrategy) Reorder(candidates []types.CandidateNode) {
	// 随机策略不需要预排序
}

// === 自适应策略 ===

// AdaptiveStrategy 自适应策略
// 根据当前状态动态切换策略
type AdaptiveStrategy struct {
	qualityStrategy *QualityFirstStrategy
	latencyStrategy *LatencyFirstStrategy
	randomStrategy  *WeightedRandomStrategy

	// 切换阈值
	highConflictThreshold float64
	lowConflictThreshold  float64

	// 当前状态
	currentConflictRate float64
}

func NewAdaptiveStrategy(seed int64) *AdaptiveStrategy {
	return &AdaptiveStrategy{
		qualityStrategy:       NewQualityFirstStrategy(0.3),
		latencyStrategy:       NewLatencyFirstStrategy(),
		randomStrategy:        NewWeightedRandomStrategy(seed),
		highConflictThreshold: 0.2,
		lowConflictThreshold:  0.05,
	}
}

func (s *AdaptiveStrategy) Name() string {
	return Adaptive
}

func (s *AdaptiveStrategy) UpdateConflictRate(rate float64) {
	s.currentConflictRate = rate
}

func (s *AdaptiveStrategy) Select(candidates []types.CandidateNode, k int) []types.CandidateNode {
	// 根据冲突率选择策略
	if s.currentConflictRate > s.highConflictThreshold {
		// 高冲突：使用加权随机策略
		return s.randomStrategy.Select(candidates, k)
	} else if s.currentConflictRate < s.lowConflictThreshold {
		// 低冲突：使用质量优先
		return s.qualityStrategy.Select(candidates, k)
	} else {
		// 中等冲突：使用延迟优先
		return s.latencyStrategy.Select(candidates, k)
	}
}

func (s *AdaptiveStrategy) Reorder(candidates []types.CandidateNode) {
	if s.currentConflictRate > s.highConflictThreshold {
		s.latencyStrategy.Reorder(candidates)
	} else {
		s.qualityStrategy.Reorder(candidates)
	}
}
