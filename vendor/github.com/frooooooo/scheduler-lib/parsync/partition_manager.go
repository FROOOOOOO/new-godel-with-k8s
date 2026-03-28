package parsync

import (
	"hash/fnv"
	"sync"
)

// PartitionManager 分区管理器（纯算法，不依赖 K8s）
type PartitionManager struct {
	mu sync.RWMutex

	numPartitions int

	// 节点到分区的映射
	nodeToPartition map[string]int

	// 分区到节点列表的映射
	partitionToNodes map[int][]string
}

// NewPartitionManager 创建分区管理器
func NewPartitionManager(numPartitions int) *PartitionManager {
	if numPartitions <= 0 {
		numPartitions = 4
	}

	pm := &PartitionManager{
		numPartitions:    numPartitions,
		nodeToPartition:  make(map[string]int),
		partitionToNodes: make(map[int][]string),
	}

	// 初始化分区
	for i := 0; i < numPartitions; i++ {
		pm.partitionToNodes[i] = make([]string, 0)
	}

	return pm
}

// AssignNode 分配节点到分区（使用一致性哈希）
func (pm *PartitionManager) AssignNode(nodeName string) int {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	// 检查是否已分配
	if partitionID, exists := pm.nodeToPartition[nodeName]; exists {
		return partitionID
	}

	// 使用 FNV 哈希
	h := fnv.New32a()
	h.Write([]byte(nodeName))
	partitionID := int(h.Sum32() % uint32(pm.numPartitions))

	pm.nodeToPartition[nodeName] = partitionID
	pm.partitionToNodes[partitionID] = append(pm.partitionToNodes[partitionID], nodeName)

	return partitionID
}

// RemoveNode 移除节点
func (pm *PartitionManager) RemoveNode(nodeName string) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	partitionID, exists := pm.nodeToPartition[nodeName]
	if !exists {
		return
	}

	delete(pm.nodeToPartition, nodeName)

	// 从分区节点列表中移除
	nodes := pm.partitionToNodes[partitionID]
	for i, name := range nodes {
		if name == nodeName {
			pm.partitionToNodes[partitionID] = append(nodes[:i], nodes[i+1:]...)
			break
		}
	}
}

// GetPartitionID 获取节点所属分区
func (pm *PartitionManager) GetPartitionID(nodeName string) int {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	if partitionID, exists := pm.nodeToPartition[nodeName]; exists {
		return partitionID
	}

	// 未分配时计算（不持久化）
	h := fnv.New32a()
	h.Write([]byte(nodeName))
	return int(h.Sum32() % uint32(pm.numPartitions))
}

// GetPartitionNodes 获取分区内的所有节点
func (pm *PartitionManager) GetPartitionNodes(partitionID int) []string {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	nodes := pm.partitionToNodes[partitionID]
	result := make([]string, len(nodes))
	copy(result, nodes)
	return result
}

// GetAllPartitions 获取所有分区 ID
func (pm *PartitionManager) GetAllPartitions() []int {
	partitions := make([]int, pm.numPartitions)
	for i := 0; i < pm.numPartitions; i++ {
		partitions[i] = i
	}
	return partitions
}

// GetPartitionCount 获取分区数量
func (pm *PartitionManager) GetPartitionCount() int {
	return pm.numPartitions
}

// GetNodeCount 获取节点总数
func (pm *PartitionManager) GetNodeCount() int {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return len(pm.nodeToPartition)
}

// GetPartitionNodeCount 获取分区内节点数量
func (pm *PartitionManager) GetPartitionNodeCount(partitionID int) int {
	pm.mu.RLock()
	defer pm.mu.RUnlock()
	return len(pm.partitionToNodes[partitionID])
}

// RebalanceCheck 检查分区是否平衡
func (pm *PartitionManager) RebalanceCheck() (balanced bool, maxDiff int) {
	pm.mu.RLock()
	defer pm.mu.RUnlock()

	if pm.numPartitions == 0 {
		return true, 0
	}

	minCount := int(^uint(0) >> 1) // MaxInt
	maxCount := 0

	for _, nodes := range pm.partitionToNodes {
		count := len(nodes)
		if count < minCount {
			minCount = count
		}
		if count > maxCount {
			maxCount = count
		}
	}

	diff := maxCount - minCount
	// 允许 ±1 的偏差
	return diff <= 1, diff
}
