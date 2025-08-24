package types

import (
	"sync"
	"time"
)

// BlockMetadata 是存储在映射表中的值，包含了单个数据块的所有元数据。
// 它是线程安全的，其内部字段的修改需要获取锁。
// 只有Replicas与LastUpdate是读写数据，其他都是只读数据
type BlockMetadata struct {
	mu sync.RWMutex

	ID         BlockID           // 数据块的 ID
	Size       uint64            // 数据块的大小（字节）
	Replicas   []*DataServerInfo // 持有该数据块副本的 DataServer 节点列表
	Checksum   uint32            // 数据的 CRC32 校验和，在 Client 完成写入后由 MetaServer 最终确认并存储
	LastUpdate time.Time         // 最后更新时间
}

// 增加副本信息
func (b *BlockMetadata) AddReplicas(replicas []*DataServerInfo, updateTime time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// 检查副本是否已存在，避免重复添加
	existingReplicaIDs := make(map[string]struct{}, len(b.Replicas))
	for _, existing := range b.Replicas {
		existingReplicaIDs[existing.ID] = struct{}{}
	}

	// 只添加不存在的副本
	for _, replica := range replicas {
		if _, exists := existingReplicaIDs[replica.ID]; !exists {
			b.Replicas = append(b.Replicas, replica)
			existingReplicaIDs[replica.ID] = struct{}{}
		}
	}

	b.LastUpdate = updateTime
}

// 移除副本信息
func (b *BlockMetadata) RemoveReplicas(replicaIDs []string, updateTime time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	// 如果待删除列表为空，则无需操作
	if len(replicaIDs) == 0 {
		b.LastUpdate = updateTime
		return
	}

	// 将待删除 ID 放入 map 中，便于快速查找
	toRemove := make(map[string]struct{}, len(replicaIDs))
	for _, id := range replicaIDs {
		toRemove[id] = struct{}{}
	}

	// 使用原地算法（in-place）过滤切片，避免额外内存分配
	n := 0
	for _, r := range b.Replicas {
		if _, found := toRemove[r.ID]; !found {
			b.Replicas[n] = r // 保留不需删除的元素
			n++
		}
	}
	// 为了防止内存泄漏，需要将后续不再使用的指针置为 nil
	for i := n; i < len(b.Replicas); i++ {
		b.Replicas[i] = nil
	}
	b.Replicas = b.Replicas[:n] // 截断切片

	b.LastUpdate = updateTime // 更新最后修改时间
}

// 获取副本信息(返回深拷贝)
func (b *BlockMetadata) GetReplicas() []*DataServerInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()

	copyReplicas := make([]*DataServerInfo, len(b.Replicas))
	copy(copyReplicas, b.Replicas)
	return copyReplicas
}

// 获取块的深拷贝
func (b *BlockMetadata) Copy() *BlockMetadata {
	b.mu.RLock()
	defer b.mu.RUnlock()

	copyReplicas := make([]*DataServerInfo, len(b.Replicas))
	copy(copyReplicas, b.Replicas)

	return &BlockMetadata{
		ID:         b.ID,
		Size:       b.Size,
		Replicas:   copyReplicas,
		Checksum:   b.Checksum,
		LastUpdate: b.LastUpdate,
	}
}

// === DataServer 相关类型 ===

type DataServerInfo struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	RackID   string `json:"rack_id"`
	Capacity uint64 `json:"capacity"`
}

// DataServerMetadata 是 DataServer 的元数据
type DataServerMetadata struct {
	Static  DataServerInfo     `json:"static"`  // 静态元数据
	Dynamic *DSDynamicMetadata `json:"dynamic"` // 动态元数据
}

func NewDataServerMetadata(serverInfo *DataServerInfo) *DataServerMetadata {
	if serverInfo == nil {
		return nil
	}

	return &DataServerMetadata{
		Static:  *serverInfo,
		Dynamic: &DSDynamicMetadata{BlockIDs: make(map[BlockID]struct{})},
	}
}

func (d *DataServerMetadata) Copy() *DataServerMetadata {
	return &DataServerMetadata{
		Static:  d.Static,
		Dynamic: d.Dynamic.Copy(),
	}
}

// DSDynamicMetadata 是 DataServer 的动态元数据
type DSDynamicMetadata struct {
	UseCapacity uint64               `json:"use_capacity"` // 已使用的存储容量（字节）
	BlockIDs    map[BlockID]struct{} `json:"block_ids"`    // DataServer 上存储的所有BlockID集合
	mu          sync.RWMutex         `json:"-"`            // 保护BlockIDs的并发访问
}

func (d *DSDynamicMetadata) AddBlocks(blocksMeta []*BlockMetadata) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, b := range blocksMeta {
		d.BlockIDs[b.ID] = struct{}{}
		d.UseCapacity += b.Size
	}
}

// RemoveBlockID 从DataServer中移除指定的BlockID，并减少已使用容量
func (d *DSDynamicMetadata) RemoveBlockID(blocksMeta []*BlockMetadata) {
	d.mu.Lock()
	defer d.mu.Unlock()

	for _, meta := range blocksMeta {
		if _, exists := d.BlockIDs[meta.ID]; exists {
			delete(d.BlockIDs, meta.ID)
			d.UseCapacity -= meta.Size
		}
	}
}

// GetBlockIDs 获取BlockIDs的拷贝，确保线程安全
func (d *DSDynamicMetadata) GetBlockIDs() map[BlockID]struct{} {
	d.mu.RLock()
	defer d.mu.RUnlock()

	copyBlockIDs := make(map[BlockID]struct{}, len(d.BlockIDs))
	for id := range d.BlockIDs {
		copyBlockIDs[id] = struct{}{}
	}
	return copyBlockIDs
}

// GetUseCapacity 获取已使用的存储容量
func (d *DSDynamicMetadata) GetUseCapacity() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()

	return d.UseCapacity
}

// GetBlockCount 获取DataServer上的块总数
func (d *DSDynamicMetadata) GetBlockCount() uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()

	return uint64(len(d.BlockIDs))
}

// Copy 创建 DSDynamicMetadata 的副本
func (d *DSDynamicMetadata) Copy() *DSDynamicMetadata {
	d.mu.RLock()
	defer d.mu.RUnlock()

	copyBlockIDs := make(map[BlockID]struct{}, len(d.BlockIDs))
	for id := range d.BlockIDs {
		copyBlockIDs[id] = struct{}{}
	}

	return &DSDynamicMetadata{
		UseCapacity: d.UseCapacity,
		BlockIDs:    copyBlockIDs,
	}
}
