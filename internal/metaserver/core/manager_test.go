package core

import (
	"minfs/internal/metaserver/types"
	"minfs/pkg/logger"

	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetadataManagerBasicOperations(t *testing.T) {
	// 创建测试配置
	config := &MetadataManagerConfig{
		ReplicationFactor:  3,
		SmallFileThreshold: 1024,
		BlockSize:          1024 * 1024,
	}

	// 创建日志器
	logcfg := logger.DefaultConfig()
	logcfg.OutputPaths = []string{"app.log"}
	applog, err := logger.NewLogger(logcfg)
	require.NoError(t, err)

	// 创建 MetadataManager
	mm := NewMetadataManager(config, applog)

	// 测试创建命名空间
	t.Run("CreateNamespace", func(t *testing.T) {
		cmd := &types.CreateNamespaceCommand{
			Namespace:  "test-namespace",
			CreateTime: time.Now(),
		}
		future := mm.ApplyCreateNamespaceCommand(cmd)
		assert.NoError(t, future.Error)

		// 验证命名空间已创建
		_, exists := mm.namespaces.Load("test-namespace")
		assert.True(t, exists)
	})

	// 测试创建文件
	t.Run("CreateFile", func(t *testing.T) {
		cmd := &types.CreateFileCommand{
			Namespace:  "test-namespace",
			Path:       "/testfile.txt",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future := mm.ApplyCreateFileCommand(cmd)
		assert.NoError(t, future.Error)

		// 验证文件已创建
		val, exists := mm.namespaces.Load("test-namespace")
		assert.True(t, exists)
		ns := val.(*Namespace)
		_, err := ns.GetInodeByPath("/testfile.txt")
		assert.NoError(t, err)
	})

	// 测试创建目录
	t.Run("CreateDirectory", func(t *testing.T) {
		cmd := &types.CreateDirectoryCommand{
			Namespace:  "test-namespace",
			Path:       "/testdir",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future := mm.ApplyCreateDirectoryCommand(cmd)
		assert.NoError(t, future.Error)

		// 验证目录已创建
		val, exists := mm.namespaces.Load("test-namespace")
		assert.True(t, exists)
		ns := val.(*Namespace)
		inode, err := ns.GetInodeByPath("/testdir")
		assert.NoError(t, err)
		assert.True(t, inode.IsDirectory())
	})

	// 测试获取文件属性
	t.Run("GetFileAttr", func(t *testing.T) {
		fileAttr, err := mm.GetFileAttr("test-namespace", "/testfile.txt")
		assert.NoError(t, err)
		assert.NotNil(t, fileAttr)
		assert.Equal(t, "/testfile.txt", fileAttr.Path)
		assert.Equal(t, types.InodeTypeFile, fileAttr.Type)
	})

	// 测试列出目录内容
	t.Run("ListDirectory", func(t *testing.T) {
		attrs, err := mm.ListDirectory("test-namespace", "/")
		assert.NoError(t, err)
		assert.Len(t, attrs, 2) // testfile.txt 和 testdir
	})

	// 测试删除文件
	t.Run("DeleteFile", func(t *testing.T) {
		cmd := &types.DeleteFileOrDirCommand{
			Namespace:  "test-namespace",
			Path:       "/testfile.txt",
			DeleteTime: time.Now(),
		}
		future := mm.ApplyDeleteFileOrDirCommand(cmd)
		assert.NoError(t, future.Error)

		// 验证文件已删除
		_, err := mm.GetFileAttr("test-namespace", "/testfile.txt")
		assert.Error(t, err)
		assert.Equal(t, ErrPathNotExist, err)
	})
}

func TestMetadataManagerDataServerOperations(t *testing.T) {
	// 创建测试配置
	config := &MetadataManagerConfig{
		ReplicationFactor:  3,
		SmallFileThreshold: 1024,
		BlockSize:          1024 * 1024,
	}

	// 创建日志器
	logcfg := logger.DefaultConfig()
	logcfg.Level = "debug"
	logcfg.OutputPaths = []string{"app.log"}
	applog, err := logger.NewLogger(logcfg)
	require.NoError(t, err)

	// 创建 MetadataManager
	mm := NewMetadataManager(config, applog)

	// 创建一些测试 DataServer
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
	server3 := &types.DataServerInfo{
		ID:       "server-3",
		Address:  "127.0.0.1:8083",
		RackID:   "rack-1",
		Capacity: 10000,
	}

	// 测试更新 DataServer 状态
	t.Run("UpdateDataServers", func(t *testing.T) {
		serverMeta1 := types.NewDataServerMetadata(server1)
		serverMeta2 := types.NewDataServerMetadata(server2)
		serverMeta3 := types.NewDataServerMetadata(server3)

		cmd := &types.UpdateDataServersCommand{
			ActiveServers: []*types.DataServerMetadata{serverMeta1, serverMeta2, serverMeta3},
			UpdateTime:    time.Now(),
		}
		future := mm.ApplyUpdateDataServersCommand(cmd)
		assert.NoError(t, future.Error)

		// 验证 DataServer 已更新
		activeServers := mm.GetActiveDataServers()
		assert.Len(t, activeServers, 3)
		_, exists := activeServers["server-1"]
		assert.True(t, exists)
		_, exists = activeServers["server-2"]
		assert.True(t, exists)
		_, exists = activeServers["server-3"]
		assert.True(t, exists)
	})

	// 测试写入提交和块管理
	t.Run("WriteCommitAndBlockManagement", func(t *testing.T) {
		// 首先创建一个文件
		createCmd := &types.CreateFileCommand{
			Namespace:  "test-namespace",
			Path:       "/testfile.txt",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future := mm.ApplyCreateFileCommand(createCmd)
		assert.NoError(t, future.Error)

		// 提交写入
		writeCmd := &types.WriteCommitCommand{
			Namespace:  "test-namespace",
			Path:       "/testfile.txt",
			CommitTime: time.Now(),
			CommitBlocks: []types.CommitBlock{
				{
					BlockID:  "block-1",
					Size:     1024,
					Checksum: 12345,
					Replicas: []*types.DataServerInfo{server1, server2, server3},
				},
			},
		}
		future = mm.ApplyWriteCommitCommand(writeCmd)
		assert.NoError(t, future.Error)

		// 验证块元数据已创建
		blockMeta, exists := mm.blockManager.Get("block-1")
		assert.True(t, exists)
		assert.NotNil(t, blockMeta)
		assert.Equal(t, "block-1", string(blockMeta.ID))
		assert.Equal(t, uint64(1024), blockMeta.Size)
		assert.Equal(t, uint32(12345), blockMeta.Checksum)
		assert.Len(t, blockMeta.GetReplicas(), 3)

		// 验证 DataServer 的块统计信息已更新
		activeServers := mm.GetActiveDataServers()
		assert.Equal(t, uint64(1024), activeServers["server-1"].Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(1024), activeServers["server-2"].Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(1024), activeServers["server-3"].Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(1), activeServers["server-1"].Dynamic.GetBlockCount())
		assert.Equal(t, uint64(1), activeServers["server-2"].Dynamic.GetBlockCount())
		assert.Equal(t, uint64(1), activeServers["server-3"].Dynamic.GetBlockCount())
		applog.Debug("dataserver元数据信息", logger.Any("activeServers", activeServers))
	})
}

func TestMetadataManagerRecursiveDelete(t *testing.T) {
	// 创建测试配置
	config := &MetadataManagerConfig{
		ReplicationFactor:  3,
		SmallFileThreshold: 1024,
		BlockSize:          1024 * 1024,
	}

	// 创建日志器
	logcfg := logger.DefaultConfig()
	logcfg.OutputPaths = []string{"app.log"}
	applog, err := logger.NewLogger(logcfg)
	require.NoError(t, err)

	// 创建 MetadataManager
	mm := NewMetadataManager(config, applog)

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
	server3 := &types.DataServerInfo{
		ID:       "server-3",
		Address:  "127.0.0.1:8083",
		RackID:   "rack-1",
		Capacity: 10000,
	}

	// 更新 DataServer 状态
	serverMeta1 := types.NewDataServerMetadata(server1)
	serverMeta2 := types.NewDataServerMetadata(server2)
	serverMeta3 := types.NewDataServerMetadata(server3)

	updateCmd := &types.UpdateDataServersCommand{
		ActiveServers: []*types.DataServerMetadata{serverMeta1, serverMeta2, serverMeta3},
		UpdateTime:    time.Now(),
	}
	future := mm.ApplyUpdateDataServersCommand(updateCmd)
	assert.NoError(t, future.Error)

	// 创建命名空间
	createNsCmd := &types.CreateNamespaceCommand{
		Namespace:  "test-recursive-delete",
		CreateTime: time.Now(),
	}
	future = mm.ApplyCreateNamespaceCommand(createNsCmd)
	assert.NoError(t, future.Error)

	// 创建目录结构
	t.Run("CreateDirectoryStructure", func(t *testing.T) {
		// 创建父目录
		createDirCmd := &types.CreateDirectoryCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateDirectoryCommand(createDirCmd)
		assert.NoError(t, future.Error)

		// 创建子目录
		createDirCmd = &types.CreateDirectoryCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/subdir1",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateDirectoryCommand(createDirCmd)
		assert.NoError(t, future.Error)

		createDirCmd = &types.CreateDirectoryCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/subdir2",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateDirectoryCommand(createDirCmd)
		assert.NoError(t, future.Error)

		// 创建文件
		createFileCmd := &types.CreateFileCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/file1.txt",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateFileCommand(createFileCmd)
		assert.NoError(t, future.Error)

		createFileCmd = &types.CreateFileCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/subdir1/file2.txt",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateFileCommand(createFileCmd)
		assert.NoError(t, future.Error)

		createFileCmd = &types.CreateFileCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/subdir2/file3.txt",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateFileCommand(createFileCmd)
		assert.NoError(t, future.Error)

		// 为文件添加数据块
		writeCmd := &types.WriteCommitCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/file1.txt",
			CommitTime: time.Now(),
			CommitBlocks: []types.CommitBlock{
				{
					BlockID:  "block-1",
					Size:     1024,
					Checksum: 12345,
					Replicas: []*types.DataServerInfo{server1, server2, server3},
				},
			},
		}
		future = mm.ApplyWriteCommitCommand(writeCmd)
		assert.NoError(t, future.Error)

		writeCmd = &types.WriteCommitCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent/subdir1/file2.txt",
			CommitTime: time.Now(),
			CommitBlocks: []types.CommitBlock{
				{
					BlockID:  "block-2",
					Size:     2048,
					Checksum: 67890,
					Replicas: []*types.DataServerInfo{server1, server2, server3},
				},
			},
		}
		future = mm.ApplyWriteCommitCommand(writeCmd)
		assert.NoError(t, future.Error)

		// 验证目录结构已创建
		attrs, err := mm.ListDirectory("test-recursive-delete", "/parent")
		assert.NoError(t, err)
		assert.Len(t, attrs, 3) // subdir1, subdir2, file1.txt

		attrs, err = mm.ListDirectory("test-recursive-delete", "/parent/subdir1")
		assert.NoError(t, err)
		assert.Len(t, attrs, 1) // file2.txt

		attrs, err = mm.ListDirectory("test-recursive-delete", "/parent/subdir2")
		assert.NoError(t, err)
		assert.Len(t, attrs, 1) // file3.txt
	})

	// 测试递归删除目录
	t.Run("RecursiveDeleteDirectory", func(t *testing.T) {
		deleteCmd := &types.DeleteFileOrDirCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/parent",
			DeleteTime: time.Now(),
		}
		future := mm.ApplyDeleteFileOrDirCommand(deleteCmd)
		assert.NoError(t, future.Error)

		// 验证返回结果
		assert.NotNil(t, future.Data)
		deleteResult, ok := future.Data.(*types.DeleteCommandResult)
		assert.True(t, ok, "返回结果应该是 DeleteCommandResult 类型")
		assert.NotNil(t, deleteResult)

		// 验证删除的块数量
		assert.Len(t, deleteResult.DeletedBlocks, 2, "应该删除2个数据块")

		// 验证删除的块信息
		blockIDs := make([]string, 0, len(deleteResult.DeletedBlocks))
		for _, block := range deleteResult.DeletedBlocks {
			blockIDs = append(blockIDs, string(block.ID))
		}
		assert.Contains(t, blockIDs, "block-1")
		assert.Contains(t, blockIDs, "block-2")

		// 验证目录已被删除
		_, err := mm.GetFileAttr("test-recursive-delete", "/parent")
		assert.Error(t, err)
		assert.Equal(t, ErrPathNotExist, err)

		// 验证子目录和文件也被删除
		_, err = mm.GetFileAttr("test-recursive-delete", "/parent/subdir1")
		assert.Error(t, err)
		assert.Equal(t, ErrPathNotExist, err)

		_, err = mm.GetFileAttr("test-recursive-delete", "/parent/file1.txt")
		assert.Error(t, err)
		assert.Equal(t, ErrPathNotExist, err)

		// 验证块元数据已被清理
		_, exists := mm.blockManager.Get("block-1")
		assert.False(t, exists, "block-1 应该已被删除")

		_, exists = mm.blockManager.Get("block-2")
		assert.False(t, exists, "block-2 应该已被删除")

		// 验证 DataServer 的块统计信息已更新
		activeServers := mm.GetActiveDataServers()
		assert.Equal(t, uint64(0), activeServers["server-1"].Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(0), activeServers["server-2"].Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(0), activeServers["server-3"].Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(0), activeServers["server-1"].Dynamic.GetBlockCount())
		assert.Equal(t, uint64(0), activeServers["server-2"].Dynamic.GetBlockCount())
		assert.Equal(t, uint64(0), activeServers["server-3"].Dynamic.GetBlockCount())
	})

	// 测试删除空目录（非递归）
	t.Run("DeleteEmptyDirectory", func(t *testing.T) {
		// 创建空目录
		createDirCmd := &types.CreateDirectoryCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/empty-dir",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateDirectoryCommand(createDirCmd)
		assert.NoError(t, future.Error)

		// 删除空目录
		deleteCmd := &types.DeleteFileOrDirCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/empty-dir",
			DeleteTime: time.Now(),
		}
		future = mm.ApplyDeleteFileOrDirCommand(deleteCmd)
		assert.NoError(t, future.Error)

		// 验证返回结果（空目录删除应该没有 Data）
		assert.Nil(t, future.Data)

		// 验证目录已被删除
		_, err := mm.GetFileAttr("test-recursive-delete", "/empty-dir")
		assert.Error(t, err)
		assert.Equal(t, ErrPathNotExist, err)
	})

	// 测试删除单个文件
	t.Run("DeleteSingleFile", func(t *testing.T) {
		// 创建文件
		createFileCmd := &types.CreateFileCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/single-file.txt",
			CreateTime: time.Now(),
			ModifyTime: time.Now(),
		}
		future = mm.ApplyCreateFileCommand(createFileCmd)
		assert.NoError(t, future.Error)

		// 添加数据块
		writeCmd := &types.WriteCommitCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/single-file.txt",
			CommitTime: time.Now(),
			CommitBlocks: []types.CommitBlock{
				{
					BlockID:  "block-single",
					Size:     512,
					Checksum: 11111,
					Replicas: []*types.DataServerInfo{server1, server2, server3},
				},
			},
		}
		future = mm.ApplyWriteCommitCommand(writeCmd)
		assert.NoError(t, future.Error)

		// 删除文件
		deleteCmd := &types.DeleteFileOrDirCommand{
			Namespace:  "test-recursive-delete",
			Path:       "/single-file.txt",
			DeleteTime: time.Now(),
		}
		future = mm.ApplyDeleteFileOrDirCommand(deleteCmd)
		assert.NoError(t, future.Error)

		// 验证返回结果
		assert.NotNil(t, future.Data)
		deleteResult, ok := future.Data.(*types.DeleteCommandResult)
		assert.True(t, ok, "返回结果应该是 DeleteCommandResult 类型")
		assert.NotNil(t, deleteResult)
		assert.Len(t, deleteResult.DeletedBlocks, 1, "应该删除1个数据块")
		assert.Equal(t, "block-single", string(deleteResult.DeletedBlocks[0].ID))

		// 验证文件已被删除
		_, err := mm.GetFileAttr("test-recursive-delete", "/single-file.txt")
		assert.Error(t, err)
		assert.Equal(t, ErrPathNotExist, err)
	})
}

func TestMetadataManagerWritePlan(t *testing.T) {
	// 创建测试配置
	config := &MetadataManagerConfig{
		ReplicationFactor:  3,
		SmallFileThreshold: 1024,
		BlockSize:          1024 * 1024,
	}

	// 创建日志器
	logcfg := logger.DefaultConfig()
	logcfg.OutputPaths = []string{"app.log"}
	applog, err := logger.NewLogger(logcfg)
	require.NoError(t, err)

	// 创建 MetadataManager
	mm := NewMetadataManager(config, applog)

	// 创建一些测试 DataServer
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
	server3 := &types.DataServerInfo{
		ID:       "server-3",
		Address:  "127.0.0.1:8083",
		RackID:   "rack-1",
		Capacity: 10000,
	}

	// 更新 DataServer 状态
	serverMeta1 := types.NewDataServerMetadata(server1)
	serverMeta2 := types.NewDataServerMetadata(server2)
	serverMeta3 := types.NewDataServerMetadata(server3)

	cmd := &types.UpdateDataServersCommand{
		ActiveServers: []*types.DataServerMetadata{serverMeta1, serverMeta2, serverMeta3},
		UpdateTime:    time.Now(),
	}
	future := mm.ApplyUpdateDataServersCommand(cmd)
	assert.NoError(t, future.Error)

	// 创建一个文件
	createCmd := &types.CreateFileCommand{
		Namespace:  "test-namespace",
		Path:       "/testfile.txt",
		CreateTime: time.Now(),
		ModifyTime: time.Now(),
	}
	future = mm.ApplyCreateFileCommand(createCmd)
	assert.NoError(t, future.Error)

	// 测试小文件写入计划
	t.Run("SmallFileWritePlan", func(t *testing.T) {
		plan, err := mm.GetWritePlan("test-namespace", "/testfile.txt", 512)
		assert.NoError(t, err)
		assert.NotNil(t, plan)
		assert.Equal(t, types.WritePlanType_INLINE, plan.Type)
	})

	// 测试大文件写入计划
	t.Run("LargeFileWritePlan", func(t *testing.T) {
		plan, err := mm.GetWritePlan("test-namespace", "/testfile.txt", 2*1024*1024) // 2MB
		assert.NoError(t, err)
		assert.NotNil(t, plan)
		assert.Equal(t, types.WritePlanType_CHUNKED, plan.Type)
		assert.Len(t, plan.BlockPlans, 2) // 应该分成2个块
		for _, blockPlan := range plan.BlockPlans {
			assert.Len(t, blockPlan.Replicas, 3) // 每个块应该有3个副本
		}
	})
}

func TestMetadataManagerDataServerDynamicInfo(t *testing.T) {
	// 创建测试配置
	config := &MetadataManagerConfig{
		ReplicationFactor:  3,
		SmallFileThreshold: 1024,
		BlockSize:          1024 * 1024,
	}

	// 创建日志器
	logcfg := logger.DefaultConfig()
	logcfg.OutputPaths = []string{"app.log"}
	applog, err := logger.NewLogger(logcfg)
	require.NoError(t, err)

	// 创建 MetadataManager
	mm := NewMetadataManager(config, applog)

	// 创建一些测试 DataServer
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
	server3 := &types.DataServerInfo{
		ID:       "server-3",
		Address:  "127.0.0.1:8083",
		RackID:   "rack-1",
		Capacity: 10000,
	}

	// 更新 DataServer 状态
	serverMeta1 := types.NewDataServerMetadata(server1)
	serverMeta2 := types.NewDataServerMetadata(server2)
	serverMeta3 := types.NewDataServerMetadata(server3)

	cmd := &types.UpdateDataServersCommand{
		ActiveServers: []*types.DataServerMetadata{serverMeta1, serverMeta2, serverMeta3},
		UpdateTime:    time.Now(),
	}
	future := mm.ApplyUpdateDataServersCommand(cmd)
	assert.NoError(t, future.Error)

	// 创建命名空间
	createNsCmd := &types.CreateNamespaceCommand{
		Namespace:  "test-dynamic-info",
		CreateTime: time.Now(),
	}
	future = mm.ApplyCreateNamespaceCommand(createNsCmd)
	assert.NoError(t, future.Error)

	// 创建一个文件
	createFileCmd := &types.CreateFileCommand{
		Namespace:  "test-dynamic-info",
		Path:       "/testfile.txt",
		CreateTime: time.Now(),
		ModifyTime: time.Now(),
	}
	future = mm.ApplyCreateFileCommand(createFileCmd)
	assert.NoError(t, future.Error)

	// 提交写入
	writeCmd := &types.WriteCommitCommand{
		Namespace:  "test-dynamic-info",
		Path:       "/testfile.txt",
		CommitTime: time.Now(),
		CommitBlocks: []types.CommitBlock{
			{
				BlockID:  "block-1",
				Size:     1024,
				Checksum: 12345,
				Replicas: []*types.DataServerInfo{server1, server2, server3},
			},
			{
				BlockID:  "block-2",
				Size:     2048,
				Checksum: 67890,
				Replicas: []*types.DataServerInfo{server1, server2, server3},
			},
		},
	}
	future = mm.ApplyWriteCommitCommand(writeCmd)
	assert.NoError(t, future.Error)

	// 验证 DataServer 的动态信息
	t.Run("VerifyDataServerDynamicInfoAfterWriteCommit", func(t *testing.T) {
		activeServers := mm.GetActiveDataServers()

		// 验证 server-1 的动态信息
		server1Meta, exists := activeServers["server-1"]
		assert.True(t, exists)
		assert.Equal(t, uint64(3072), server1Meta.Dynamic.GetUseCapacity()) // 1024 + 2048
		assert.Equal(t, uint64(2), server1Meta.Dynamic.GetBlockCount())     // 2 blocks

		// 验证 server-2 的动态信息
		server2Meta, exists := activeServers["server-2"]
		assert.True(t, exists)
		assert.Equal(t, uint64(3072), server2Meta.Dynamic.GetUseCapacity()) // 1024 + 2048
		assert.Equal(t, uint64(2), server2Meta.Dynamic.GetBlockCount())     // 2 blocks

		// 验证 server-3 的动态信息
		server3Meta, exists := activeServers["server-3"]
		assert.True(t, exists)
		assert.Equal(t, uint64(3072), server3Meta.Dynamic.GetUseCapacity()) // 1024 + 2048
		assert.Equal(t, uint64(2), server3Meta.Dynamic.GetBlockCount())     // 2 blocks
	})

	// 测试删除文件后 DataServer 动态信息的更新
	t.Run("VerifyDataServerDynamicInfoAfterDelete", func(t *testing.T) {
		// 删除文件
		deleteCmd := &types.DeleteFileOrDirCommand{
			Namespace:  "test-dynamic-info",
			Path:       "/testfile.txt",
			DeleteTime: time.Now(),
		}
		future := mm.ApplyDeleteFileOrDirCommand(deleteCmd)
		assert.NoError(t, future.Error)

		// 验证 DataServer 的动态信息已更新
		activeServers := mm.GetActiveDataServers()

		// 验证 server-1 的动态信息
		server1Meta, exists := activeServers["server-1"]
		assert.True(t, exists)
		assert.Equal(t, uint64(0), server1Meta.Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(0), server1Meta.Dynamic.GetBlockCount())

		// 验证 server-2 的动态信息
		server2Meta, exists := activeServers["server-2"]
		assert.True(t, exists)
		assert.Equal(t, uint64(0), server2Meta.Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(0), server2Meta.Dynamic.GetBlockCount())

		// 验证 server-3 的动态信息
		server3Meta, exists := activeServers["server-3"]
		assert.True(t, exists)
		assert.Equal(t, uint64(0), server3Meta.Dynamic.GetUseCapacity())
		assert.Equal(t, uint64(0), server3Meta.Dynamic.GetBlockCount())
	})
}
