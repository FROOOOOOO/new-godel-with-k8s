package stats

import (
	"math"
)

// ProbabilityCalculator 概率计算器
type ProbabilityCalculator struct {
	// 衰减因子
	decayFactor float64

	// 最小概率（避免某个选项概率为0）
	minProbability float64

	// 平滑因子（Laplace 平滑）
	smoothingFactor float64
}

// NewProbabilityCalculator 创建概率计算器
func NewProbabilityCalculator() *ProbabilityCalculator {
	return &ProbabilityCalculator{
		decayFactor:     0.95,
		minProbability:  0.01,
		smoothingFactor: 0.0,
	}
}

// CalculateAdoptionProbability 计算采纳概率
// P(候选 rank 或之后被采纳) = sum(counts[rank:]) / sum(counts)
func (pc *ProbabilityCalculator) CalculateAdoptionProbability(counts []int64, rank int) float64 {
	if len(counts) == 0 || rank >= len(counts) {
		return pc.minProbability
	}

	// Laplace 平滑
	total := float64(0)
	afterRank := float64(0)

	for i, count := range counts {
		smoothed := float64(count) + pc.smoothingFactor
		total += smoothed
		if i >= rank {
			afterRank += smoothed
		}
	}

	if total == 0 {
		return pc.minProbability
	}

	prob := afterRank / total

	// 确保最小概率
	if prob < pc.minProbability {
		prob = pc.minProbability
	}

	return prob
}

// CalculateConflictRate 计算冲突率
func (pc *ProbabilityCalculator) CalculateConflictRate(successCount, failureCount int64) float64 {
	total := successCount + failureCount
	if total == 0 {
		return 0
	}
	return float64(failureCount) / float64(total)
}

// ExponentialDecay 指数衰减
func (pc *ProbabilityCalculator) ExponentialDecay(oldValue float64, newSample float64) float64 {
	return pc.decayFactor*oldValue + (1-pc.decayFactor)*newSample
}

// CalculateUpdateProbability 计算本地状态更新概率
// 这是论文核心公式：P(更新第i个备选) = 1 - sum(P[0:i]) / sum(P)
func (pc *ProbabilityCalculator) CalculateUpdateProbability(counts []int64, rank int) float64 {
	if rank == 0 {
		return 1.0 // 首选一定更新
	}

	if len(counts) == 0 || rank >= len(counts) {
		return pc.minProbability
	}

	// sum(P[0:rank])
	beforeRank := float64(0)
	total := float64(0)

	for i, count := range counts {
		smoothed := float64(count) + pc.smoothingFactor
		total += smoothed
		if i < rank {
			beforeRank += smoothed
		}
	}

	if total == 0 {
		return 1.0 / float64(rank+1)
	}

	// P(更新) = 1 - sum(P[0:rank]) / sum(P)
	prob := 1.0 - beforeRank/total

	// 确保最小概率
	if prob < pc.minProbability {
		prob = pc.minProbability
	}

	return prob
}

// NormalizeProbabilities 归一化概率分布
func (pc *ProbabilityCalculator) NormalizeProbabilities(probs []float64) []float64 {
	if len(probs) == 0 {
		return probs
	}

	total := float64(0)
	for _, p := range probs {
		total += p
	}

	if total == 0 {
		// 均匀分布
		uniform := 1.0 / float64(len(probs))
		result := make([]float64, len(probs))
		for i := range result {
			result[i] = uniform
		}
		return result
	}

	result := make([]float64, len(probs))
	for i, p := range probs {
		result[i] = p / total
	}
	return result
}

// Entropy 计算熵（用于评估分布均匀性）
func (pc *ProbabilityCalculator) Entropy(probs []float64) float64 {
	normalized := pc.NormalizeProbabilities(probs)

	entropy := float64(0)
	for _, p := range normalized {
		if p > 0 {
			entropy -= p * math.Log2(p)
		}
	}
	return entropy
}
