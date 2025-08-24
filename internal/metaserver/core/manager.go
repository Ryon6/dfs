package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"

	"minfs/internal/metaserver/types"
	"minfs/pkg/logger"

	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-uuid"
)

// MetadataManager 是核心状态层的主要组件
// 它实现了 StateMachineApplier 接口，管理所有内存中的元数据
type MetadataManager struct {
	// 核心数据结构
	namespaces   sync.Map // key: string(namespace), value: *Namespace
	blockManager *BlockManager

	// 集群状态
	// 使用原子指针实现对 activeDataServers 的无锁读取
	activeDataServers atomic.Pointer[map[string]*DataServerMetadata] // 活动的 DataServer 列表

	// 配置信息
	config *MetadataManagerConfig

	// 日志记录器
	applog logger.Logger
}

// 确保 MetadataManager 实现了 StateMachineApplier 接口
var _ types.StateMachineApplier = (*MetadataManager)(nil)

// NewMetadataManager 创建新的元数据管理器实例
func NewMetadataManager(config *MetadataManagerConfig, applog logger.Logger) *MetadataManager {
	mm := &MetadataManager{
		blockManager: NewBlockManager(),
		config:       config,
		applog:       applog.With(logger.String("component", "MetadataManager")),
	}
	// 初始化空的 activeDataServers map
	mm.activeDataServers.Store(&map[string]*DataServerMetadata{})
	return mm
}

// === 实现 StateMachineApplier 接口的 Apply 方法 ===

// ApplyCreateNamespaceCommand 应用创建命名空间指令
func (mm *MetadataManager) ApplyCreateNamespaceCommand(cmd *types.CreateNamespaceCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyCreateNamespaceCommand"), logger.String("namespace", cmd.Namespace))

	// 检查命名空间是否已存在
	if _, exists := mm.namespaces.Load(cmd.Namespace); exists {
		applog.Error("命名空间已存在", logger.String("namespace", cmd.Namespace))
		return ApplyFuture{Error: ErrPathExist}
	}

	// 创建新的命名空间
	ns := NewNamespace(cmd.Namespace, cmd.CreateTime)
	mm.namespaces.Store(cmd.Namespace, ns)

	applog.Info("创建命名空间成功", logger.String("namespace", cmd.Namespace))
	return ApplyFuture{Error: nil}
}

// ApplyCreateFileCommand 应用创建文件指令
func (mm *MetadataManager) ApplyCreateFileCommand(cmd *types.CreateFileCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyCreateFileCommand"), logger.String("namespace", cmd.Namespace), logger.String("path", cmd.Path))

	// 检查命名空间是否存在
	val, ok := mm.namespaces.Load(cmd.Namespace)
	var ns *Namespace
	if !ok {
		// 只有当路径是根目录下的文件时才自动创建命名空间
		if isRootPath(cmd.Path, false) {
			applog.Info("命名空间不存在，正在自动创建命名空间", logger.String("namespace", cmd.Namespace))
			ns = NewNamespace(cmd.Namespace, cmd.CreateTime)
			mm.namespaces.Store(cmd.Namespace, ns)
		} else {
			applog.Error("命名空间不存在", logger.String("namespace", cmd.Namespace))
			return ApplyFuture{Error: ErrNamespaceNotFound}
		}
	} else {
		ns = val.(*Namespace)
	}

	if err := ns.CreateFile(cmd.Path, cmd.CreateTime, cmd.ModifyTime); err != nil {
		applog.Error("创建文件失败", logger.String("path", cmd.Path), logger.Error(err))
		return ApplyFuture{Error: err}
	}

	applog.Info("创建文件成功", logger.String("path", cmd.Path))
	return ApplyFuture{Error: nil}
}

// ApplyCreateDirectoryCommand 应用创建目录指令
func (mm *MetadataManager) ApplyCreateDirectoryCommand(cmd *types.CreateDirectoryCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyCreateDirectoryCommand"), logger.String("namespace", cmd.Namespace), logger.String("path", cmd.Path))

	// 检查命名空间是否存在
	val, ok := mm.namespaces.Load(cmd.Namespace)
	var ns *Namespace
	if !ok {
		// 当路径是根目录下的目录时自动创建命名空间
		if isRootPath(cmd.Path, true) {
			applog.Info("命名空间不存在，正在自动创建命名空间", logger.String("namespace", cmd.Namespace))
			ns = NewNamespace(cmd.Namespace, cmd.CreateTime)
			mm.namespaces.Store(cmd.Namespace, ns)
		} else {
			applog.Error("命名空间不存在", logger.String("namespace", cmd.Namespace))
			return ApplyFuture{Error: ErrNamespaceNotFound}
		}
	} else {
		ns = val.(*Namespace)
	}

	if err := ns.CreateDirectory(cmd.Path, cmd.CreateTime, cmd.ModifyTime); err != nil {
		applog.Error("创建目录失败", logger.String("path", cmd.Path), logger.Error(err))
		return ApplyFuture{Error: err}
	}

	applog.Info("创建目录成功", logger.String("path", cmd.Path))
	return ApplyFuture{Error: nil}
}

// ApplyDeleteFileOrDirCommand 应用删除文件或目录指令
func (mm *MetadataManager) ApplyDeleteFileOrDirCommand(cmd *types.DeleteFileOrDirCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyDeleteFileOrDirCommand"), logger.String("namespace", cmd.Namespace), logger.String("path", cmd.Path))
	val, ok := mm.namespaces.Load(cmd.Namespace)
	if !ok {
		applog.Error("命名空间不存在")
		return ApplyFuture{Error: ErrNamespaceNotFound}
	}
	ns := val.(*Namespace)

	// 先尝试调用非递归删除
	deletedInode, err := ns.DeleteFileOrDir(cmd.Path, cmd.DeleteTime)
	if err == nil {
		// 删除成功，按照已有逻辑执行
		if deletedInode.IsFile() {
			applyDeleteFuture := mm.cleanupFileBlocks(deletedInode)
			applog.Info("删除文件成功", logger.Int("deleted_blocks", len(applyDeleteFuture.DeletedBlocks)))
			return ApplyFuture{Error: nil, Data: applyDeleteFuture}
		}

		applog.Info("删除空目录成功")
		return ApplyFuture{Error: nil}
	}

	// 如果返回目录不为空的错误，则进行递归删除
	if errors.Is(err, ErrNotEmpty) {
		applog.Warn("目录不为空，开始递归删除", logger.String("path", cmd.Path))

		deletedInodes, err := ns.DeleteDirectoryRecursive(cmd.Path, cmd.DeleteTime)
		if err != nil {
			applog.Error("递归删除目录失败", logger.Error(err))
			return ApplyFuture{Error: err}
		}

		// 收集所有删除的文件的数据块信息并合并为一个结果
		var allDeletedBlocks []*DeleteBlock

		for _, inode := range deletedInodes {
			if inode.IsFile() {
				deleteResult := mm.cleanupFileBlocks(inode)
				allDeletedBlocks = append(allDeletedBlocks, deleteResult.DeletedBlocks...)
			}
		}

		applog.Info("递归删除目录成功",
			logger.Int("deleted_inodes", len(deletedInodes)),
			logger.Int("total_deleted_blocks", len(allDeletedBlocks)))

		// 如果有文件的数据块需要清理，返回合并后的DeleteCommandResult
		if len(allDeletedBlocks) > 0 {
			mergedResult := &DeleteCommandResult{
				DeletedBlocks: allDeletedBlocks,
			}
			return ApplyFuture{Error: nil, Data: mergedResult}
		}

		return ApplyFuture{Error: nil}
	}

	// 其他错误，直接返回
	applog.Error("删除文件或目录失败", logger.Error(err))
	return ApplyFuture{Error: err}
}

// ApplyWriteCommitCommand 应用写入提交指令
func (mm *MetadataManager) ApplyWriteCommitCommand(cmd *types.WriteCommitCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyWriteCommitCommand"), logger.String("namespace", cmd.Namespace), logger.String("path", cmd.Path))

	// 获取对应namespace
	val, exist := mm.namespaces.Load(cmd.Namespace)
	if !exist {
		applog.Error("命名空间不存在", logger.String("namespace", cmd.Namespace))
		return ApplyFuture{Error: ErrNamespaceNotFound}
	}
	nm := val.(*Namespace)

	// 获取文件 Inode
	inode, err := nm.GetInodeByPath(cmd.Path)
	if err != nil {
		applog.Error("获取文件 Inode 失败", logger.Error(err))
		return ApplyFuture{Error: err}
	}

	// 更新文件对应 inode
	commitBlocks := cmd.CommitBlocks
	serverToUpdate := make(map[string][]*BlockMetadata)
	inode.Lock()
	for _, block := range commitBlocks {
		// 更新 inode
		inode.Blocks = append(inode.Blocks, block.BlockID)
		inode.Size += block.Size

		// 更新 blockManager
		blockMetadata := &BlockMetadata{
			ID:         block.BlockID,
			Size:       block.Size,
			Replicas:   block.Replicas,
			Checksum:   block.Checksum,
			LastUpdate: cmd.CommitTime,
		}
		mm.blockManager.Set(block.BlockID, blockMetadata)

		// 维护 serverToUpdate 映射，键为 serverID
		for _, replica := range block.Replicas {
			serverToUpdate[replica.ID] = append(serverToUpdate[replica.ID], blockMetadata)
		}
	}
	inode.ModifyTime = cmd.CommitTime
	inode.Unlock()

	for serverID, blocksMeta := range serverToUpdate {
		mm.addBlocksToDataServer(serverID, blocksMeta)
	}

	applog.Info("写入提交成功", logger.String("path", cmd.Path))
	return ApplyFuture{Error: nil}
}

// ApplyAddReplicaCommand 应用添加副本指令
func (mm *MetadataManager) ApplyAddReplicaCommand(cmd *types.AddReplicaCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyAddReplicaCommand"), logger.Int("replica_count", len(cmd.Replicas)))

	// 获取当前活跃的DataServer列表
	activeDataServers := mm.activeDataServers.Load()

	// 创建map来记录每个DataServer需要更新的BlockMetadata
	dataServerUpdates := make(map[string][]*BlockMetadata)

	// 遍历所有需要添加副本的块
	for _, replicaInfo := range cmd.Replicas {
		blockID := replicaInfo.BlockID

		// 1. 更新BlockMetadata，添加所有目标DataServer作为副本
		success := mm.blockManager.AddReplica(blockID, replicaInfo.TargetDataServers, cmd.AddTime)
		if !success {
			applog.Error("添加副本失败，块不存在",
				logger.String("block_id", string(blockID)))
			continue
		}

		// 2. 记录目标DataServer需要更新的BlockIDs
		for _, targetServer := range replicaInfo.TargetDataServers {
			if _, exists := (*activeDataServers)[targetServer.ID]; exists {
				// 获取该块的BlockMetadata
				if blockMeta, exists := mm.blockManager.Get(blockID); exists {
					// 将BlockMetadata添加到对应DataServer的更新列表中
					dataServerUpdates[targetServer.ID] = append(dataServerUpdates[targetServer.ID], blockMeta)
					applog.Info("记录DataServer需要更新的BlockID",
						logger.String("block_id", string(blockID)),
						logger.String("dataserver_id", targetServer.ID))
				}
			} else {
				applog.Error("目标DataServer不存在",
					logger.String("dataserver_id", targetServer.ID),
					logger.String("block_id", string(blockID)))
			}
		}
	}

	// 3. 一次性更新所有DataServer的BlockIDs
	for serverID, blockMetas := range dataServerUpdates {
		if serverMeta, exists := (*activeDataServers)[serverID]; exists {
			serverMeta.Dynamic.AddBlocks(blockMetas)
			applog.Info("成功批量更新DataServer的BlockIDs",
				logger.String("dataserver_id", serverID),
				logger.Int("block_count", len(blockMetas)))
		}
	}

	return ApplyFuture{Error: nil}
}

// ApplyWriteSmallFileCommand 应用写入小文件指令
func (mm *MetadataManager) ApplyWriteSmallFileCommand(cmd *types.WriteSmallFileCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyWriteSmallFileCommand"),
		logger.String("namespace", cmd.Namespace),
		logger.String("path", cmd.Path),
	)

	val, ok := mm.namespaces.Load(cmd.Namespace)
	if !ok {
		applog.Error("命名空间不存在")
		return ApplyFuture{Error: ErrNamespaceNotFound}
	}
	ns := val.(*Namespace)

	inode, err := ns.GetInodeByPath(cmd.Path)
	if err != nil {
		applog.Error("获取 Inode 失败", logger.String("path", cmd.Path), logger.Error(err))
		return ApplyFuture{Error: err}
	}

	inode.Lock()
	defer inode.Unlock()

	inode.ModifyTime = cmd.WriteTime
	inode.InlineData = cmd.Data

	applog.Info("成功写入小文件")
	applog.Debug("小文件具体信息", logger.Any("data", cmd.Data))
	return ApplyFuture{}
}

// ApplyUpdateDataServersCommand 应用更新 DataServer 状态指令
// 当dataserver下线时，根据dataservermetadata中的BlockIds更新blockmanager中对应blockid存储的blockmetadata，
// 移除对应的replica，并返回一个新的备份副本地址与源副本地址供上层调用相应dataserver的rpc接口
func (mm *MetadataManager) ApplyUpdateDataServersCommand(cmd *types.UpdateDataServersCommand) ApplyFuture {
	applog := mm.applog.With(logger.String("method", "ApplyUpdateDataServersCommand"), logger.Int("active_servers", len(cmd.ActiveServers)))

	// 获取当前活跃的服务器列表
	oldActiveDataServers := mm.activeDataServers.Load()

	// 构建新的活跃服务器列表
	newActiveDataServers := make(map[string]*DataServerMetadata)
	for _, serverMeta := range cmd.ActiveServers {
		newActiveDataServers[serverMeta.Static.ID] = serverMeta
	}

	// 原子地交换指针
	mm.activeDataServers.Store(&newActiveDataServers)

	// 找出下线的DataServer
	offlineServers := mm.detectOfflineDataServers(oldActiveDataServers, newActiveDataServers)

	// 处理下线服务器并获取需要重新复制的块信息
	blocksToReplicate := mm.handleOfflineDataServers(oldActiveDataServers, offlineServers, cmd.UpdateTime)

	// 构建返回结果
	result := &UpdateDataServerCommandResult{
		BlocksToReplicate: blocksToReplicate,
	}

	applog.Info("更新活动 DataServer 列表成功",
		logger.Int("offline_servers", len(offlineServers)),
		logger.Int("blocks_to_replicate", len(blocksToReplicate)))
	applog.Debug("DataServer 列表", logger.Any("active_servers", newActiveDataServers), logger.Any("offline_servers", offlineServers))

	return ApplyFuture{Data: result}
}

// === 实现 StateMachineApplier 接口的查询方法 ===

// GetFileAttr 获取文件属性
func (mm *MetadataManager) GetFileAttr(namespace, path string) (*types.FileAttr, error) {
	applog := mm.applog.With(logger.String("method", "GetFileAttr"), logger.String("namespace", namespace), logger.String("path", path))

	val, exist := mm.namespaces.Load(namespace)
	if !exist {
		applog.Error("命名空间不存在", logger.String("namespace", namespace))
		return nil, ErrNamespaceNotFound
	}
	nm := val.(*Namespace)

	inode, err := nm.GetInodeByPath(path)
	if err != nil {
		applog.Error("获取 Inode 失败", logger.String("path", path), logger.Error(err))
		return nil, err
	}

	inode.RLock()
	defer inode.RUnlock()

	fileAttr := &types.FileAttr{
		Namespace:   namespace,
		Path:        path,
		Type:        inode.Type,
		Size:        inode.Size,
		CreateTime:  inode.CreateTime,
		ModifyTime:  inode.ModifyTime,
		IsSmallFile: inode.IsSmallFile(),
		InlineData:  inode.InlineData,
	}

	applog.Info("获取文件属性成功", logger.String("path", path), logger.Uint64("size", inode.Size))
	return fileAttr, nil
}

// ListDirectory 列出目录内容
func (mm *MetadataManager) ListDirectory(namespace, path string) ([]*types.FileAttr, error) {
	applog := mm.applog.With(logger.String("method", "ListDirectory"), logger.String("namespace", namespace), logger.String("path", path))

	val, exist := mm.namespaces.Load(namespace)
	if !exist {
		applog.Error("命名空间不存在", logger.String("namespace", namespace))
		return nil, ErrNamespaceNotFound
	}
	nn := val.(*Namespace)

	inodes, err := nn.ListDirectory(path)
	if err != nil {
		applog.Error("列出目录失败", logger.Error(err))
		return nil, err
	}

	attrs := make([]*types.FileAttr, len(inodes))
	for i, inode := range inodes {
		inode.RLock()
		attrs[i] = &types.FileAttr{
			Namespace:   namespace,
			Path:        buildPath(path, inode.Name),
			Type:        inode.Type,
			Size:        inode.Size,
			CreateTime:  inode.CreateTime,
			ModifyTime:  inode.ModifyTime,
			IsSmallFile: inode.IsSmallFile(),
			InlineData:  inode.InlineData,
		}
		inode.RUnlock()
	}

	applog.Info("列出目录成功", logger.Int("count", len(attrs)))
	return attrs, nil
}

// GetWritePlan 获取写入计划
func (mm *MetadataManager) GetWritePlan(namespace, path string, size uint64) (*WritePlan, error) {
	applog := mm.applog.With(logger.String("method", "GetWritePlan"), logger.String("path", path), logger.Uint64("size", size))
	val, exist := mm.namespaces.Load(namespace)
	if !exist {
		applog.Error("命名空间不存在", logger.String("namespace", namespace))
		return nil, ErrNamespaceNotFound
	}
	nn := val.(*Namespace)

	// 检查文件是否存在
	inode, err := nn.GetInodeByPath(path)
	if err != nil {
		applog.Error("文件不存在", logger.String("path", path), logger.Error(err))
		return nil, err
	}

	// 根据文件大小选择写入策略

	// 小文件（含 size == 0）
	inode.RLock()
	totalSize := size + inode.Size
	inode.RUnlock()
	if totalSize <= mm.config.SmallFileThreshold {
		applog.Info("生成小文件写入计划")
		return &WritePlan{
			Type: WritePlanType_INLINE,
			Path: path,
		}, nil
	}

	// 大文件, 生成块写入计划
	blockSize := uint64(mm.config.BlockSize)
	blockCount := (size + blockSize - 1) / blockSize
	writePlan := &WritePlan{
		Type:       WritePlanType_CHUNKED,
		Path:       path,
		BlockPlans: make([]BlockWritePlan, blockCount),
	}
	for i := uint64(0); i < blockCount; i++ {
		id, err := uuid.GenerateUUID()
		if err != nil {
			applog.Error("生成 BlockID 失败", logger.Error(err))
			return nil, err
		}

		replicas := mm.selectReplicas([]*DataServerInfo{})
		if len(replicas) != int(mm.config.ReplicationFactor) {
			applog.Error("副本数不足", logger.Int("got", len(replicas)), logger.Int("want", int(mm.config.ReplicationFactor)))
			return nil, ErrNotEnoughDataServers
		}

		offset := i * blockSize
		length := blockSize
		if last := blockCount - 1; i == last {
			remaining := size - offset
			if remaining < length {
				length = remaining
			}
		}

		writePlan.BlockPlans[i] = BlockWritePlan{
			BlockID:  BlockID(id),
			Offset:   offset,
			Length:   length,
			Replicas: replicas,
		}
	}

	applog.Info("生成写入计划成功", logger.Int("block_count", len(writePlan.BlockPlans)))
	return writePlan, nil
}

// GetReadPlan 获取读取计划
func (mm *MetadataManager) GetReadPlan(namespace, path string) (*ReadPlan, error) {
	applog := mm.applog.With(logger.String("method", "GetReadPlan"), logger.String("path", path))
	val, exist := mm.namespaces.Load(namespace)
	if !exist {
		applog.Error("命名空间不存在", logger.String("namespace", namespace))
		return nil, ErrNamespaceNotFound
	}
	nn := val.(*Namespace)

	inode, err := nn.GetInodeByPath(path)
	if err != nil {
		applog.Error("文件不存在", logger.Error(err))
		return nil, err
	}

	if inode.IsDirectory() {
		applog.Error("读取计划不支持目录")
		return nil, ErrNotFile
	}

	if inode.IsSmallFile() {
		applog.Info("生成小文件读取计划成功")
		inode.RLock()
		defer inode.RUnlock()
		return &types.ReadPlan{
			Path:        path,
			FileSize:    inode.Size,
			IsSmallFile: true,
			InlineData:  inode.InlineData,
		}, nil
	}

	// 大文件读取计划
	readPlan := &ReadPlan{
		Path:           path,
		FileSize:       inode.Size,
		IsSmallFile:    false,
		BlockReadPlans: make([]BlockReadPlan, len(inode.Blocks)),
	}

	// 大文件：构建块位置信息
	for i, blockID := range inode.Blocks {
		blockMeta, exists := mm.blockManager.Get(blockID)
		if !exists {
			return nil, ErrBlockNotFound
		}
		blockReadPlan := BlockReadPlan{
			BlockID:  blockID,
			Replicas: blockMeta.GetReplicas(),
		}
		readPlan.BlockReadPlans[i] = blockReadPlan
	}

	applog.Info("生成大文件读取计划成功")
	return readPlan, nil
}

// GetActiveDataServers 获取当前活跃的 DataServer 列表
func (mm *MetadataManager) GetActiveDataServers() map[string]*types.DataServerMetadata {
	activeDataServers := mm.activeDataServers.Load()
	if activeDataServers == nil {
		return make(map[string]*types.DataServerMetadata)
	}

	// 创建副本以避免外部修改
	result := make(map[string]*types.DataServerMetadata, len(*activeDataServers))
	for id, server := range *activeDataServers {
		result[id] = &types.DataServerMetadata{
			Static:  server.Static,
			Dynamic: server.Dynamic,
		}
	}
	return result
}

// GetAllBlocks 获取所有块的元数据
func (mm *MetadataManager) GetAllBlocks() []*BlockMetadata {
	applog := mm.applog.With(logger.String("method", "GetAllBlocks"))
	activeBlocks := mm.blockManager.GetAllBlocks()
	applog.Info("成功获取所有块元数据", logger.Int("count", len(activeBlocks)))
	return activeBlocks
}

// === 私有辅助方法 ===

// detectOfflineDataServers 检测下线的DataServer
func (mm *MetadataManager) detectOfflineDataServers(oldServers *map[string]*DataServerMetadata, newServers map[string]*DataServerMetadata) []string {
	offlineServers := make([]string, 0)
	if oldServers != nil {
		for serverID := range *oldServers {
			if _, exists := newServers[serverID]; !exists {
				offlineServers = append(offlineServers, serverID)
			}
		}
	}
	return offlineServers
}

// handleOfflineDataServers 处理下线的DataServer，返回需要重新复制的块信息
func (mm *MetadataManager) handleOfflineDataServers(oldServers *map[string]*DataServerMetadata, offlineServers []string, updateTime time.Time) []*ReplicaBlockInfo {
	applog := mm.applog.With(logger.String("method", "handleOfflineDataServers"))
	blocksToReplicate := make([]*ReplicaBlockInfo, 0)

	for _, offlineServerID := range offlineServers {
		applog.Info("检测到DataServer下线", logger.String("server_id", offlineServerID))

		// 处理单个下线的DataServer
		if blocks := mm.handleSingleOfflineServer(oldServers, offlineServerID, updateTime); len(blocks) > 0 {
			blocksToReplicate = append(blocksToReplicate, blocks...)
		}
	}

	return blocksToReplicate
}

// handleSingleOfflineServer 处理单个下线的DataServer
func (mm *MetadataManager) handleSingleOfflineServer(oldServers *map[string]*DataServerMetadata, offlineServerID string, updateTime time.Time) []*ReplicaBlockInfo {
	applog := mm.applog.With(logger.String("method", "handleSingleOfflineServer"), logger.String("offline_server_id", offlineServerID))
	blocksToReplicate := make([]*ReplicaBlockInfo, 0)

	// 从旧的活跃服务器列表中获取该服务器的元数据
	if oldServerMeta, exists := (*oldServers)[offlineServerID]; exists {
		// 获取该服务器存储的所有BlockID
		blockIDs := oldServerMeta.Dynamic.GetBlockIDs()

		applog.Info("开始处理下线DataServer的块", logger.Int("block_count", len(blockIDs)))

		// 处理每个受影响的Block
		for blockID := range blockIDs {
			if replicaInfo := mm.handleBlockReplicaFailure(blockID, offlineServerID, updateTime); replicaInfo != nil {
				blocksToReplicate = append(blocksToReplicate, replicaInfo)
			}
		}
	} else {
		applog.Warn("找不到下线的DataServer元数据")
	}

	return blocksToReplicate
}

// handleBlockReplicaFailure 处理单个块的副本故障
func (mm *MetadataManager) handleBlockReplicaFailure(blockID types.BlockID, offlineServerID string, updateTime time.Time) *ReplicaBlockInfo {
	applog := mm.applog.With(logger.String("method", "handleBlockReplicaFailure"),
		logger.String("block_id", string(blockID)),
		logger.String("offline_server_id", offlineServerID))

	blockMeta, exists := mm.blockManager.Get(blockID)
	if !exists {
		applog.Warn("块元数据不存在")
		return nil
	}

	// 从BlockMetadata中移除下线服务器的副本
	blockMeta.RemoveReplicas([]string{offlineServerID}, updateTime)
	applog.Debug("已移除下线服务器的副本")

	// 获取更新后的副本列表
	remainingReplicas := blockMeta.GetReplicas()

	// 检查是否需要重新选择副本
	requiredReplicas := int(mm.config.ReplicationFactor)
	currentReplicas := len(remainingReplicas)

	if currentReplicas >= requiredReplicas {
		applog.Debug("副本数量足够，无需重新复制",
			logger.Int("current_replicas", currentReplicas),
			logger.Int("required_replicas", requiredReplicas))
		return nil // 不需要重新复制
	}

	// 需要增加新的副本
	neededReplicas := requiredReplicas - currentReplicas
	applog.Info("需要增加新的副本",
		logger.Int("needed_replicas", neededReplicas),
		logger.Int("remaining_replicas", currentReplicas))

	// 选择新的副本位置（排除已存在的副本）
	newReplicas := mm.selectReplicas(remainingReplicas)

	if len(newReplicas) < neededReplicas {
		applog.Warn("无法找到足够的DataServer进行副本复制",
			logger.Int("needed", neededReplicas),
			logger.Int("available", len(newReplicas)))
		return nil
	}

	// 选择前neededReplicas个新副本
	selectedNewReplicas := newReplicas[:neededReplicas]

	// 如果还有剩余副本，选择第一个作为源副本
	if len(remainingReplicas) == 0 {
		applog.Warn("没有可用的源副本进行复制")
		return nil
	}

	sourceReplica := remainingReplicas[0]

	// 添加到需要复制的块列表
	replicaInfo := &ReplicaBlockInfo{
		BlockID:           blockID,
		SourceDataServer:  *sourceReplica,
		TargetDataServers: selectedNewReplicas,
	}

	applog.Info("需要重新复制块",
		logger.String("source_server", sourceReplica.ID),
		logger.Any("selected_new_replicas", selectedNewReplicas),
	)

	return replicaInfo
}

// addBlockToDataServer 将blockID添加到指定DataServer的BlockIDs集合中
func (mm *MetadataManager) addBlocksToDataServer(serverID string, blocksMeta []*BlockMetadata) {
	activeDataServers := mm.activeDataServers.Load()
	if server, ok := (*activeDataServers)[serverID]; ok {
		server.Dynamic.AddBlocks(blocksMeta)
	} else {
		mm.applog.Warn("尝试添加块到不存在的DataServer", logger.String("server_id", serverID))
	}
}

// removeBlockFromDataServer 从指定DataServer的BlockIDs集合中删除blockID
func (mm *MetadataManager) removeBlockFromDataServer(serverID string, blocksMeta []*BlockMetadata) {
	activeDataServers := mm.activeDataServers.Load()
	if server, exist := (*activeDataServers)[serverID]; exist {
		server.Dynamic.RemoveBlockID(blocksMeta)
	} else {
		mm.applog.Warn("尝试删除块从不存在的DataServer", logger.String("server_id", serverID))
	}

}

// cleanupFileBlocks 清理文件的数据块
func (mm *MetadataManager) cleanupFileBlocks(inode *Inode) *DeleteCommandResult {

	deleteBlocks := make([]*DeleteBlock, 0, len(inode.Blocks))
	deleteBlocksMeta := make(map[string][]*BlockMetadata) // serverID -> 删除的块的元数据数组
	// 遍历所有数据块，计算每个服务器需要释放的总容量
	for _, blockID := range inode.Blocks {
		metadata, exists := mm.blockManager.Get(blockID)
		blockReplicas := metadata.GetReplicas()
		if !exists {
			continue // 如果块元数据不存在，则跳过
		}

		for _, serverInfo := range blockReplicas {
			deleteBlocksMeta[serverInfo.ID] = append(deleteBlocksMeta[serverInfo.ID], metadata)
		}
		mm.blockManager.Remove(blockID) // 从全局映射中移除数据块

		deleteBlocks = append(deleteBlocks, &DeleteBlock{
			ID:       blockID,
			Replicas: blockReplicas,
		})
	}

	// 一次性更新所有受影响的 DataServer 的统计信息
	for serverID, blocksMeta := range deleteBlocksMeta {
		mm.removeBlockFromDataServer(serverID, blocksMeta)
	}

	return &DeleteCommandResult{DeletedBlocks: deleteBlocks}
}

// selectReplicas 选择副本位置
// 如果existingReplicas为空，则从所有活动的DataServer中选择副本位置
// 如果existingReplicas不为空，则从剩余的DataServer中选择副本位置，以满足副本数要求
func (mm *MetadataManager) selectReplicas(existingReplicas []*DataServerInfo) []*DataServerInfo {
	activeDataServers := *mm.activeDataServers.Load()
	totalActiveServers := len(activeDataServers)

	// 计算需要选择的副本数量
	requiredReplicas := int(mm.config.ReplicationFactor)
	existingCount := len(existingReplicas)
	needToSelect := requiredReplicas - existingCount

	if needToSelect <= 0 {
		// 已满足副本数要求，返回空切片
		return []*DataServerInfo{}
	}

	// 收集所有活动的DataServer
	allServers := make([]*DataServerInfo, 0, totalActiveServers)
	for _, ds := range activeDataServers {
		dataserverInfo := ds.Static
		allServers = append(allServers, &dataserverInfo)
	}

	// 如果总的活动服务器数不足，无法满足要求
	if totalActiveServers < requiredReplicas {
		return nil
	}

	// 过滤掉已存在的副本
	availableServers := make([]*DataServerInfo, 0)
	existingIDs := make(map[string]bool)
	for _, replica := range existingReplicas {
		existingIDs[replica.ID] = true
	}

	for _, server := range allServers {
		if !existingIDs[server.ID] {
			availableServers = append(availableServers, server)
		}
	}

	// 如果没有可用的服务器，返回nil
	if len(availableServers) < needToSelect {
		return nil
	}

	// 使用新的机架感知和负载均衡策略选择服务器
	return mm.selectReplicasWithRackAwareness(availableServers, needToSelect)
}

// selectReplicasWithRackAwareness 使用机架感知和负载均衡策略选择副本
func (mm *MetadataManager) selectReplicasWithRackAwareness(availableServers []*DataServerInfo, needToSelect int) []*DataServerInfo {
	// 按机架ID分组
	rackGroups := mm.groupServersByRack(availableServers)

	// 在每个机架内按负载排序
	mm.sortServersByLoadInRacks(rackGroups)

	// 随机排序机架ID，避免偏向固定机架
	rackIDs := mm.getShuffledRackIDs(rackGroups)

	// 使用轮询方式从每个机架选择负载最低的服务器
	return mm.selectServersRoundRobin(rackGroups, rackIDs, needToSelect)
}

// groupServersByRack 将服务器按机架ID分组
func (mm *MetadataManager) groupServersByRack(servers []*DataServerInfo) map[string][]*DataServerInfo {
	rackGroups := make(map[string][]*DataServerInfo)

	for _, server := range servers {
		// 获取完整的DataServerMetadata以访问UseCapacity
		activeDataServers := mm.activeDataServers.Load()
		if ds, exists := (*activeDataServers)[server.ID]; exists {
			rackGroups[ds.Static.RackID] = append(rackGroups[ds.Static.RackID], &ds.Static)
		}
	}

	return rackGroups
}

// sortServersByLoadInRacks 在每个机架内按已用容量升序排序
func (mm *MetadataManager) sortServersByLoadInRacks(rackGroups map[string][]*DataServerInfo) {
	activeDataServers := mm.activeDataServers.Load()

	for rackID, servers := range rackGroups {
		// 根据已用容量排序，优先选择负载最低的服务器
		sort.Slice(servers, func(i, j int) bool {
			ds1, exists1 := (*activeDataServers)[servers[i].ID]
			ds2, exists2 := (*activeDataServers)[servers[j].ID]

			if !exists1 || !exists2 {
				return false
			}

			// 按已用容量升序排序
			return ds1.Dynamic.GetUseCapacity() < ds2.Dynamic.GetUseCapacity()
		})
		rackGroups[rackID] = servers
	}
}

// getShuffledRackIDs 随机排序机架ID列表，避免固定偏向
func (mm *MetadataManager) getShuffledRackIDs(rackGroups map[string][]*DataServerInfo) []string {
	rackIDs := make([]string, 0, len(rackGroups))
	for rackID := range rackGroups {
		rackIDs = append(rackIDs, rackID)
	}

	// 随机打乱机架顺序
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	r.Shuffle(len(rackIDs), func(i, j int) {
		rackIDs[i], rackIDs[j] = rackIDs[j], rackIDs[i]
	})

	return rackIDs
}

// selectServersRoundRobin 使用轮询方式从每个机架选择服务器
func (mm *MetadataManager) selectServersRoundRobin(rackGroups map[string][]*DataServerInfo, rackIDs []string, needToSelect int) []*DataServerInfo {
	selected := make([]*DataServerInfo, 0, needToSelect)

	// 记录每个机架已经选择的索引位置
	rackIndices := make(map[string]int)

	// 轮询选择，直到选出所需数量的服务器
	for len(selected) < needToSelect {
		for _, rackID := range rackIDs {
			servers := rackGroups[rackID]
			if len(servers) == 0 {
				continue
			}

			// 获取当前机架的索引
			index := rackIndices[rackID]
			if index >= len(servers) {
				continue // 该机架已无可用服务器
			}

			// 选择当前机架中负载最低的服务器
			selectedServer := servers[index]
			selected = append(selected, selectedServer)

			// 更新索引，下次从下一个位置开始
			rackIndices[rackID] = index + 1

			if len(selected) >= needToSelect {
				break
			}
		}

		// 如果所有机架都遍历完仍未选够，继续下一轮
		allRacksExhausted := true
		for _, rackID := range rackIDs {
			if rackIndices[rackID] < len(rackGroups[rackID]) {
				allRacksExhausted = false
				break
			}
		}

		if allRacksExhausted {
			break
		}
	}

	return selected
}

// buildPath 构建完整路径
func buildPath(parent, name string) string {
	if parent == "/" {
		return "/" + name
	}
	return parent + "/" + name
}

// isRootPath 判断路径是否是根目录下的路径
// treatRootAsResult 参数决定如何处理根目录路径：
// - true: 根目录路径返回 true
// - false: 根目录路径返回 false
func isRootPath(path string, treatRootAsResult bool) bool {
	// 规范化路径
	cleanedPath := filepath.Clean(path)

	// 如果路径是根目录，根据参数决定返回值
	if cleanedPath == "/" {
		return treatRootAsResult
	}

	// 获取父目录
	parent := filepath.Dir(cleanedPath)

	// 如果父目录是根目录，则是根目录下的路径
	return parent == "/"
}

// ===== 快照相关方法 =====

// SnapshotData 定义快照数据结构
type SnapshotData struct {
	Namespaces        map[string]*NamespaceSnapshot  `json:"namespaces"`
	BlockMetadataMap  map[string]*BlockMetadata      `json:"block_metadata"`
	ActiveDataServers map[string]*DataServerMetadata `json:"active_data_servers"`
	Config            *MetadataManagerConfig         `json:"config"`
}

// NamespaceSnapshot 定义命名空间快照结构
type NamespaceSnapshot struct {
	FileSystemName string         `json:"filesystem_name"`
	InodeIDGen     uint64         `json:"inode_id_gen"`
	Root           *InodeSnapshot `json:"root"`
}

// InodeSnapshot 定义 Inode 快照结构
type InodeSnapshot struct {
	ID         uint64                    `json:"id"`
	Type       InodeType                 `json:"type"`
	Size       uint64                    `json:"size"`
	Name       string                    `json:"name"`
	CreateTime time.Time                 `json:"create_time"`
	ModifyTime time.Time                 `json:"modify_time"`
	Children   map[string]*InodeSnapshot `json:"children,omitempty"`
	Blocks     []BlockID                 `json:"blocks,omitempty"`
	InlineData []byte                    `json:"inline_data,omitempty"`
}

// SaveSnapshot 保存快照
func (mm *MetadataManager) SaveSnapshot() ([]byte, error) {
	applog := mm.applog.With(logger.String("method", "SaveSnapshot"))

	// 创建快照数据结构
	snapshot := &SnapshotData{
		Namespaces:        make(map[string]*NamespaceSnapshot),
		BlockMetadataMap:  make(map[string]*BlockMetadata),
		ActiveDataServers: make(map[string]*DataServerMetadata),
		Config:            mm.config,
	}

	// 1. 保存所有命名空间
	mm.namespaces.Range(func(key, value any) bool {
		namespace := key.(string)
		ns := value.(*Namespace)

		// 保存命名空间状态
		nsSnapshot := &NamespaceSnapshot{
			FileSystemName: ns.FileSystemName,
			InodeIDGen:     ns.InodeIDGen.Load(),
		}

		// 递归保存 Inode 树
		nsSnapshot.Root = mm.saveInodeRecursive(ns.Root)

		snapshot.Namespaces[namespace] = nsSnapshot
		return true
	})

	// 2. 保存所有数据块元数据
	mm.blockManager.store.IterCb(func(key string, meta *BlockMetadata) {
		// 创建副本以避免并发访问问题

		metaCopy := &BlockMetadata{
			ID:         meta.ID,
			Size:       meta.Size,
			Replicas:   meta.GetReplicas(),
			Checksum:   meta.Checksum,
			LastUpdate: meta.LastUpdate,
		}

		snapshot.BlockMetadataMap[key] = metaCopy
	})

	// 3. 保存活动 DataServer 列表
	activeDataServers := mm.activeDataServers.Load()
	for id, server := range *activeDataServers {
		// 创建副本并序列化原子值
		serverCopy := &DataServerMetadata{
			Static: server.Static,
			Dynamic: &DSDynamicMetadata{
				UseCapacity: server.Dynamic.GetUseCapacity(),
				BlockIDs:    server.Dynamic.GetBlockIDs(),
			},
		}

		snapshot.ActiveDataServers[id] = serverCopy
	}

	// 序列化为 JSON
	data, err := json.Marshal(snapshot)
	if err != nil {
		applog.Error("快照序列化失败", logger.Error(err))
		return nil, fmt.Errorf("快照序列化失败: %w", err)
	}

	applog.Info("快照保存成功", logger.Int("size_bytes", len(data)))
	return data, nil
}

// saveInodeRecursive 递归保存 Inode 及其子节点
func (mm *MetadataManager) saveInodeRecursive(inode *Inode) *InodeSnapshot {
	if inode == nil {
		return nil
	}

	inode.RLock()
	defer inode.RUnlock()

	inodeSnapshot := &InodeSnapshot{
		ID:         inode.ID,
		Type:       inode.Type,
		Size:       inode.Size,
		Name:       inode.Name,
		CreateTime: inode.CreateTime,
		ModifyTime: inode.ModifyTime,
	}

	// 复制文件相关数据
	if len(inode.Blocks) > 0 {
		inodeSnapshot.Blocks = make([]BlockID, len(inode.Blocks))
		copy(inodeSnapshot.Blocks, inode.Blocks)
	}
	if len(inode.InlineData) > 0 {
		inodeSnapshot.InlineData = make([]byte, len(inode.InlineData))
		copy(inodeSnapshot.InlineData, inode.InlineData)
	}

	// 递归保存子目录
	if inode.IsDirectory() && len(inode.Children) > 0 {
		inodeSnapshot.Children = make(map[string]*InodeSnapshot)
		for name, child := range inode.Children {
			inodeSnapshot.Children[name] = mm.saveInodeRecursive(child)
		}
	}

	return inodeSnapshot
}

// RestoreFromSnapshot 从快照恢复
func (mm *MetadataManager) RestoreFromSnapshot(data []byte) error {
	applog := mm.applog.With(logger.String("method", "RestoreFromSnapshot"))
	applog.Info("开始从快照恢复")

	// 反序列化快照数据
	var snapshot SnapshotData
	if err := json.Unmarshal(data, &snapshot); err != nil {
		applog.Error("快照反序列化失败", logger.Error(err))
		return fmt.Errorf("快照反序列化失败: %w", err)
	}

	// 1. 恢复配置
	if snapshot.Config != nil {
		mm.config = snapshot.Config
	}

	// 2. 重建所有命名空间
	mm.namespaces = sync.Map{}
	for namespace, nsSnapshot := range snapshot.Namespaces {
		ns := &Namespace{
			FileSystemName: nsSnapshot.FileSystemName,
		}
		ns.InodeIDGen.Store(nsSnapshot.InodeIDGen)

		// 递归重建 Inode 树
		var err error
		ns.Root, err = mm.restoreInodeRecursive(nsSnapshot.Root, nil)
		if err != nil {
			applog.Error("恢复命名空间失败", logger.String("namespace", namespace), logger.Error(err))
			return fmt.Errorf("恢复命名空间 %s 失败: %w", namespace, err)
		}

		// 设置根节点的父指针指向自身
		if ns.Root != nil {
			ns.Root.Parent = ns.Root
		}

		mm.namespaces.Store(namespace, ns)
	}

	// 3. 重建数据块管理器
	mm.blockManager = NewBlockManager()
	for blockID, meta := range snapshot.BlockMetadataMap {
		// 创建新的 BlockMetadata 实例
		newMeta := &BlockMetadata{
			ID:         meta.ID,
			Size:       meta.Size,
			Replicas:   meta.GetReplicas(),
			Checksum:   meta.Checksum,
			LastUpdate: meta.LastUpdate,
		}

		mm.blockManager.store.Set(blockID, newMeta)
	}

	// 4. 重建活动 DataServer 列表
	newActiveDataServers := make(map[string]*DataServerMetadata)
	for id, server := range snapshot.ActiveDataServers {
		// 重新创建 DataServerMetadata，确保原子字段正确初始化
		newServer := &DataServerMetadata{
			Static: server.Static,
			Dynamic: &DSDynamicMetadata{
				UseCapacity: server.Dynamic.GetUseCapacity(),
				BlockIDs:    server.Dynamic.GetBlockIDs(),
			},
		}
		newActiveDataServers[id] = newServer
	}
	mm.activeDataServers.Store(&newActiveDataServers)

	applog.Info("从快照恢复成功",
		logger.Int("namespaces", len(snapshot.Namespaces)),
		logger.Int("blocks", len(snapshot.BlockMetadataMap)),
		logger.Int("data_servers", len(snapshot.ActiveDataServers)))
	return nil
}

// restoreInodeRecursive 递归恢复 Inode 及其子节点
func (mm *MetadataManager) restoreInodeRecursive(snapshot *InodeSnapshot, parent *Inode) (*Inode, error) {
	if snapshot == nil {
		return nil, nil
	}

	// 创建新的 Inode
	inode := &Inode{
		ID:         snapshot.ID,
		Type:       snapshot.Type,
		Size:       snapshot.Size,
		Name:       snapshot.Name,
		Parent:     parent,
		CreateTime: snapshot.CreateTime,
		ModifyTime: snapshot.ModifyTime,
	}

	// 恢复文件相关数据
	if len(snapshot.Blocks) > 0 {
		inode.Blocks = make([]BlockID, len(snapshot.Blocks))
		copy(inode.Blocks, snapshot.Blocks)
	}
	if len(snapshot.InlineData) > 0 {
		inode.InlineData = make([]byte, len(snapshot.InlineData))
		copy(inode.InlineData, snapshot.InlineData)
	}

	// 递归恢复子目录
	if inode.IsDirectory() {
		inode.Children = make(map[string]*Inode)
		for name, childSnapshot := range snapshot.Children {
			child, err := mm.restoreInodeRecursive(childSnapshot, inode)
			if err != nil {
				return nil, fmt.Errorf("恢复子节点 %s 失败: %w", name, err)
			}
			if child != nil {
				inode.Children[name] = child
			}
		}
	}

	return inode, nil
}
