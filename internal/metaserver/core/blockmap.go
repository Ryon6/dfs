package core

import (
	"minfs/internal/metaserver/types"
	"time"

	cmap "github.com/orcaman/concurrent-map/v2"
)

// 重新导出DataServerInfo类型
type DataServerInfo = types.DataServerInfo
type BlockMetadata = types.BlockMetadata

// BlockManager 是块位置映射表的管理器。
// 它封装了并发安全的 map，并提供对 BlockMetadata 进行增删改查的接口。
type BlockManager struct {
	// 使用 concurrent-map 实例作为底层存储。
	// Key 是 BlockID (string 类型)，Value 是 *BlockMetadata。
	store cmap.ConcurrentMap[string, *BlockMetadata]
}

// NewBlockManager 创建并返回一个 BlockManager 实例。
func NewBlockManager() *BlockManager {
	return &BlockManager{
		store: cmap.New[*BlockMetadata](),
	}
}

// blockIDToString 是一个内部辅助函数，用于将 BlockID 类型的 BlockID 转换为字符串，
func blockIDToString(id BlockID) string {
	return string(id)
}

// Get 获取指定 BlockID 的元数据。
// 返回元数据指针和一个布尔值，表示该键是否存在。
func (bm *BlockManager) Get(id BlockID) (*BlockMetadata, bool) {
	return bm.store.Get(blockIDToString(id))
}

// Set 添加或更新一个 BlockID 对应的元数据。
func (bm *BlockManager) Set(id BlockID, meta *BlockMetadata) {
	bm.store.Set(blockIDToString(id), meta)
}

// Remove 从映射表中删除一个 BlockID 及其元数据。
func (bm *BlockManager) Remove(id BlockID) {
	bm.store.Remove(blockIDToString(id))
}

// AddReplica 为一个指定的 Block 添加一个新的副本位置。
// 这是一个原子操作，它首先获取 BlockMetadata，然后锁定它进行修改。
func (bm *BlockManager) AddReplica(id BlockID, replicas []*DataServerInfo, addTime time.Time) bool {
	meta, ok := bm.Get(id)
	if !ok {
		return false // 块不存在
	}
	meta.AddReplicas(replicas, addTime)
	return true
}

// GetAllBlocks 获取所有块的元数据
func (bm *BlockManager) GetAllBlocks() []*BlockMetadata {
	items := bm.store.Items()
	blocks := make([]*BlockMetadata, 0, len(items))
	for _, block := range items {
		blocks = append(blocks, block)
	}
	return blocks
}
