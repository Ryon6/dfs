package types

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDataServerMetadata(t *testing.T) {
	// 创建一个 DataServerInfo
	serverInfo := &DataServerInfo{
		ID:       "server-1",
		Address:  "127.0.0.1:8080",
		RackID:   "rack-1",
		Capacity: 1000,
	}

	// 测试 NewDataServerMetadata
	t.Run("NewDataServerMetadata", func(t *testing.T) {
		// 测试正常创建
		meta := NewDataServerMetadata(serverInfo)
		require.NotNil(t, meta)
		assert.Equal(t, *serverInfo, meta.Static)
		assert.NotNil(t, meta.Dynamic)
		assert.Empty(t, meta.Dynamic.GetBlockIDs())
		assert.Equal(t, uint64(0), meta.Dynamic.GetUseCapacity())

		// 测试传入 nil
		metaNil := NewDataServerMetadata(nil)
		assert.Nil(t, metaNil)
	})

	// 测试 DSDynamicMetadata 方法
	t.Run("DSDynamicMetadata", func(t *testing.T) {
		meta := NewDataServerMetadata(serverInfo)
		require.NotNil(t, meta)

		// 创建一些测试块元数据
		block1 := &BlockMetadata{
			ID:       "block-1",
			Size:     100,
			Replicas: []*DataServerInfo{serverInfo},
		}
		block2 := &BlockMetadata{
			ID:       "block-2",
			Size:     200,
			Replicas: []*DataServerInfo{serverInfo},
		}
		blocks := []*BlockMetadata{block1, block2}

		// 测试 AddBlocks
		meta.Dynamic.AddBlocks(blocks)
		assert.Equal(t, uint64(300), meta.Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(2), meta.Dynamic.GetBlockCount())
		blockIDs := meta.Dynamic.GetBlockIDs()
		_, exists1 := blockIDs["block-1"]
		_, exists2 := blockIDs["block-2"]
		assert.True(t, exists1)
		assert.True(t, exists2)

		// 测试 RemoveBlockID
		meta.Dynamic.RemoveBlockID([]*BlockMetadata{block1})
		assert.Equal(t, uint64(200), meta.Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(1), meta.Dynamic.GetBlockCount())
		blockIDs = meta.Dynamic.GetBlockIDs()
		_, exists1 = blockIDs["block-1"]
		_, exists2 = blockIDs["block-2"]
		assert.False(t, exists1)
		assert.True(t, exists2)
	})
}

func TestBlockMetadata(t *testing.T) {
	// 创建测试数据
	blockID := BlockID("test-block-1")
	size := uint64(1024)
	checksum := uint32(12345)
	createTime := time.Now()

	// 创建一些 DataServerInfo
	server1 := &DataServerInfo{ID: "server-1", Address: "127.0.0.1:8081", RackID: "rack-1", Capacity: 1000}
	server2 := &DataServerInfo{ID: "server-2", Address: "127.0.0.1:8082", RackID: "rack-2", Capacity: 1000}
	server3 := &DataServerInfo{ID: "server-3", Address: "127.0.0.1:8083", RackID: "rack-1", Capacity: 1000}

	// 测试 BlockMetadata 基本功能
	t.Run("BasicOperations", func(t *testing.T) {
		bm := &BlockMetadata{
			ID:         blockID,
			Size:       size,
			Replicas:   []*DataServerInfo{},
			Checksum:   checksum,
			LastUpdate: createTime,
		}

		// 验证初始状态
		assert.Equal(t, blockID, bm.ID)
		assert.Equal(t, size, bm.Size)
		assert.Equal(t, checksum, bm.Checksum)
		assert.Equal(t, createTime, bm.LastUpdate)
		assert.Empty(t, bm.GetReplicas())

		// 测试 AddReplicas
		updateTime1 := createTime.Add(time.Second)
		bm.AddReplicas([]*DataServerInfo{server1, server2}, updateTime1)
		replicas := bm.GetReplicas()
		assert.Len(t, replicas, 2)
		assert.Contains(t, replicas, server1)
		assert.Contains(t, replicas, server2)
		assert.Equal(t, updateTime1, bm.LastUpdate)

		// 测试 AddReplicas 去重
		updateTime2 := updateTime1.Add(time.Second)
		bm.AddReplicas([]*DataServerInfo{server2, server3}, updateTime2) // server2 已存在
		replicas = bm.GetReplicas()
		assert.Len(t, replicas, 3) // 应该只新增 server3
		assert.Contains(t, replicas, server1)
		assert.Contains(t, replicas, server2)
		assert.Contains(t, replicas, server3)
		assert.Equal(t, updateTime2, bm.LastUpdate)

		// 测试 RemoveReplicas
		updateTime3 := updateTime2.Add(time.Second)
		bm.RemoveReplicas([]string{"server-1", "server-3"}, updateTime3)
		replicas = bm.GetReplicas()
		assert.Len(t, replicas, 1)
		assert.Contains(t, replicas, server2)
		assert.Equal(t, updateTime3, bm.LastUpdate)

		// 测试 RemoveReplicas 删除不存在的副本
		updateTime4 := updateTime3.Add(time.Second)
		bm.RemoveReplicas([]string{"server-1", "server-4"}, updateTime4) // server-1 已删除, server-4 不存在
		replicas = bm.GetReplicas()
		assert.Len(t, replicas, 1)
		assert.Contains(t, replicas, server2)
		assert.Equal(t, updateTime4, bm.LastUpdate)
	})

	// 测试并发安全性
	t.Run("ConcurrencySafety", func(t *testing.T) {
		bm := &BlockMetadata{
			ID:         blockID,
			Size:       size,
			Replicas:   []*DataServerInfo{},
			Checksum:   checksum,
			LastUpdate: createTime,
		}

		// 并发添加副本
		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				server := &DataServerInfo{ID: fmt.Sprintf("server-%d", i)}
				bm.AddReplicas([]*DataServerInfo{server}, time.Now())
			}(i)
		}

		// 并发读取副本
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = bm.GetReplicas()
			}()
		}

		// 等待所有 goroutine 完成
		wg.Wait()

		// 验证最终状态
		replicas := bm.GetReplicas()
		assert.Len(t, replicas, 10)
	})
}