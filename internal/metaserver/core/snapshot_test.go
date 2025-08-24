package core

import (
	"minfs/internal/metaserver/types"
	"minfs/pkg/logger"

	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnapshotAndRestore(t *testing.T) {
	// 创建测试配置
	config := &MetadataManagerConfig{
		SmallFileThreshold: 1024,
		BlockSize:          1024 * 1024,
		ReplicationFactor:  3,
	}

	// 创建日志器
	logcfg := logger.DefaultConfig()
	logcfg.OutputPaths = []string{"app.log"}
	applog, err := logger.NewLogger(logcfg)
	require.NoError(t, err)

	// 创建原始 MetadataManager
	mm1 := NewMetadataManager(config, applog)

	// 创建测试命名空间
	ns := NewNamespace("test", time.Now())
	mm1.namespaces.Store("test", ns)

	// 创建一些测试文件
	createTime := time.Now()
	err = ns.CreateFile("/testfile.txt", createTime, createTime)
	require.NoError(t, err)

	err = ns.CreateDirectory("/testdir", createTime, createTime)
	require.NoError(t, err)

	err = ns.CreateFile("/testdir/subfile.txt", createTime, createTime)
	require.NoError(t, err)

	// 创建测试 DataServer
	server1 := &types.DataServerInfo{
		ID:       "server-1",
		Address:  "127.0.0.1:8081",
		RackID:   "rack-1",
		Capacity: 10000,
	}
	server2 := &types.DataServerInfo{
		ID:       "server-2",
		Address:  "127.0.0.1:8082",
		RackID:   "rack-2",
		Capacity: 10000,
	}

	// 更新 DataServer 状态
	serverMeta1 := types.NewDataServerMetadata(server1)
	serverMeta2 := types.NewDataServerMetadata(server2)

	updateCmd := &types.UpdateDataServersCommand{
		ActiveServers: []*types.DataServerMetadata{serverMeta1, serverMeta2},
		UpdateTime:    time.Now(),
	}
	future := mm1.ApplyUpdateDataServersCommand(updateCmd)
	require.NoError(t, future.Error)

	// 创建一个带块的文件
	createFileCmd := &types.CreateFileCommand{
		Namespace:  "test",
		Path:       "/testfile_with_blocks.txt",
		CreateTime: time.Now(),
		ModifyTime: time.Now(),
	}
	future = mm1.ApplyCreateFileCommand(createFileCmd)
	require.NoError(t, future.Error)

	// 提交写入，添加块元数据
	writeCmd := &types.WriteCommitCommand{
		Namespace:  "test",
		Path:       "/testfile_with_blocks.txt",
		CommitTime: time.Now(),
		CommitBlocks: []types.CommitBlock{
			{
				BlockID:  "block-1",
				Size:     1024,
				Checksum: 12345,
				Replicas: []*types.DataServerInfo{server1, server2},
			},
			{
				BlockID:  "block-2",
				Size:     2048,
				Checksum: 67890,
				Replicas: []*types.DataServerInfo{server1},
			},
		},
	}
	future = mm1.ApplyWriteCommitCommand(writeCmd)
	require.NoError(t, future.Error)

	// 保存快照
	snapshotData, err := mm1.SaveSnapshot()
	require.NoError(t, err)
	assert.NotEmpty(t, snapshotData, "快照数据为空")

	// 创建新的 MetadataManager 并从快照恢复
	mm2 := NewMetadataManager(config, applog)

	err = mm2.RestoreFromSnapshot(snapshotData)
	require.NoError(t, err, "从快照恢复失败")

	// 验证恢复的命名空间
	val, exists := mm2.namespaces.Load("test")
	require.True(t, exists, "命名空间 'test' 未恢复")
	restoredNs := val.(*Namespace)
	assert.Equal(t, "test", restoredNs.FileSystemName, "命名空间名称不匹配")

	// 验证文件是否存在
	_, err = restoredNs.GetInodeByPath("/testfile.txt")
	assert.NoError(t, err, "测试文件未恢复")

	// 验证目录是否存在
	_, err = restoredNs.GetInodeByPath("/testdir")
	assert.NoError(t, err, "测试目录未恢复")

	// 验证子文件是否存在
	_, err = restoredNs.GetInodeByPath("/testdir/subfile.txt")
	assert.NoError(t, err, "子文件未恢复")

	// 验证带块的文件是否存在
	inode, err := restoredNs.GetInodeByPath("/testfile_with_blocks.txt")
	assert.NoError(t, err, "带块的测试文件未恢复")
	assert.Len(t, inode.Blocks, 2, "文件块数量不匹配")

	// 验证块元数据是否恢复
	blockMeta1, exists := mm2.blockManager.Get("block-1")
	assert.True(t, exists, "块 block-1 未恢复")
	assert.Equal(t, "block-1", string(blockMeta1.ID))
	assert.Equal(t, uint64(1024), blockMeta1.Size)
	assert.Equal(t, uint32(12345), blockMeta1.Checksum)
	assert.Len(t, blockMeta1.GetReplicas(), 2)

	blockMeta2, exists := mm2.blockManager.Get("block-2")
	assert.True(t, exists, "块 block-2 未恢复")
	assert.Equal(t, "block-2", string(blockMeta2.ID))
	assert.Equal(t, uint64(2048), blockMeta2.Size)
	assert.Equal(t, uint32(67890), blockMeta2.Checksum)
	assert.Len(t, blockMeta2.GetReplicas(), 1)

	// 验证 DataServer 信息是否恢复
	activeDataServers := mm2.GetActiveDataServers()
	assert.Len(t, activeDataServers, 2, "DataServer 数量不匹配")
	_, exists = activeDataServers["server-1"]
	assert.True(t, exists, "DataServer server-1 未恢复")
	_, exists = activeDataServers["server-2"]
	assert.True(t, exists, "DataServer server-2 未恢复")

	// 验证 DataServer 的块统计信息是否恢复
	assert.Equal(t, uint64(3072), activeDataServers["server-1"].Dynamic.GetUseCapacity()) // 1024 + 2048
	assert.Equal(t, uint64(1024), activeDataServers["server-2"].Dynamic.GetUseCapacity()) // 1024
	assert.Equal(t, uint64(2), activeDataServers["server-1"].Dynamic.GetBlockCount())     // block-1 and block-2
	assert.Equal(t, uint64(1), activeDataServers["server-2"].Dynamic.GetBlockCount())     // block-1

	t.Log("快照和恢复功能测试通过")
}
