package service

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"minfs/gen/dataserver"
	"minfs/gen/metaserver"
	"minfs/internal/metaserver/etcdclient"
	"minfs/internal/metaserver/raft"
	"minfs/internal/metaserver/types"

	"minfs/pkg/logger"
	"path/filepath"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
)

// MetaService 实现服务层（Service Layer）的业务逻辑
// 作为 Proposer，负责处理所有业务操作并与 Raft 层协调
type MetaService struct {
	// 依赖注入的组件
	address      string                                        // 当前 MetaServer 的网络地址
	raftNode     raft.RaftNodeInterface                        // Raft 节点接口
	stateManager types.StateMachineApplier                     // 状态机应用接口（只读操作）
	etcdClient   etcdclient.EtcdClientInterface                // etcd 客户端接口
	dnClients    map[string]dataserver.DataServerServiceClient // dataserverID -> DataNodeServiceClient
	applog       logger.Logger                                 // 日志记录器
}

// NewMetaService 创建新的 MetaService 实例
func NewMetaService(
	address string,
	raftNode raft.RaftNodeInterface,
	stateManager types.StateMachineApplier,
	etcdClient etcdclient.EtcdClientInterface,
	applog logger.Logger,
) *MetaService {
	return &MetaService{
		address:      address,
		raftNode:     raftNode,
		stateManager: stateManager,
		etcdClient:   etcdClient,
		dnClients:    make(map[string]dataserver.DataServerServiceClient),
		applog:       applog.With(logger.String("service", "MetaService")),
	}
}

// =====================================================
// 1. 命名空间与元数据操作 (Namespace & Metadata Operations)
// =====================================================

func (s *MetaService) CreateNamespace(ctx context.Context, req *metaserver.CreateNamespaceRequest) (*metaserver.CreateNamespaceResponse, error) {
	applog := s.applog.With(logger.String("method", "CreateNamespace"), logger.String("namespace", req.Namespace))

	// 创建命令
	now := time.Now()
	createCmd := types.CreateNamespaceCommand{
		Namespace:  req.Namespace,
		CreateTime: now,
	}

	if err := s.proposeWithLog(applog, "提议创建命名空间失败", types.CommandCreateNamespace, now, createCmd); err != nil {
		return &metaserver.CreateNamespaceResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	applog.Info("创建命名空间成功")
	return &metaserver.CreateNamespaceResponse{Status: metaserver.Status_OK}, nil
}

// Mkdir 创建目录
func (s *MetaService) Mkdir(ctx context.Context, req *metaserver.MkdirRequest) (*metaserver.MkdirResponse, error) {
	applog, namespace, path, err := s.preparePath("Mkdir", req.Path)
	if err != nil {
		return &metaserver.MkdirResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	now := time.Now()
	createDirCmd := CreateDirectoryCommand{
		Namespace:  namespace,
		Path:       path,
		CreateTime: now,
		ModifyTime: now,
	}

	if err := s.proposeWithLog(applog, "提议创建目录命令失败", types.CommandCreateDirectory, now, createDirCmd); err != nil {
		return &metaserver.MkdirResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	applog.Info("创建目录成功")
	return &metaserver.MkdirResponse{Status: metaserver.Status_OK}, nil
}

// CreateFile 创建文件
func (s *MetaService) CreateFile(ctx context.Context, req *metaserver.CreateFileRequest) (*metaserver.CreateFileResponse, error) {
	applog, namespace, path, err := s.preparePath("CreateFile", req.Path)
	if err != nil {
		return &metaserver.CreateFileResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	now := time.Now()
	createFileCmd := CreateFileCommand{
		Namespace:  namespace,
		Path:       path,
		CreateTime: now,
		ModifyTime: now,
	}

	if err := s.proposeWithLog(applog, "提议创建文件命令失败", types.CommandCreateFile, now, createFileCmd); err != nil {
		return &metaserver.CreateFileResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	applog.Info("创建文件成功")
	return &metaserver.CreateFileResponse{Status: metaserver.Status_OK}, nil
}

// Delete 删除文件或目录
func (s *MetaService) Delete(ctx context.Context, req *metaserver.DeleteRequest) (*metaserver.DeleteResponse, error) {
	applog, namespace, path, err := s.preparePath("Delete", req.Path)
	if err != nil {
		return &metaserver.DeleteResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	now := time.Now()
	deleteCmd := DeleteFileOrDirCommand{
		Namespace:  namespace,
		Path:       path,
		DeleteTime: now,
	}

	future := s.proposeCommand(types.CommandDeleteFileOrDir, now, deleteCmd)
	if future.Error != nil {
		applog.Error("提议删除命令失败", logger.Error(future.Error))
		return &metaserver.DeleteResponse{Status: metaserver.Status_ERROR_UNKNOWN}, future.Error
	}

	// 如果删除的是文件，向DataServer发送删除块请求
	if deleteResult, ok := future.Data.(*types.DeleteCommandResult); ok {
		// 按DataServer分组blockId，实现批量删除
		blocksByDataServer := make(map[string][]string) // key: DataServer ID, value: block IDs
		dataServerAddress := make(map[string]string)    // key: DataServer ID, value: address

		for _, block := range deleteResult.DeletedBlocks {
			for _, replica := range block.Replicas {
				// 使用DataServer的ID作为客户端键
				clientKey := replica.ID
				if _, exists := s.dnClients[clientKey]; exists {
					// 将blockId添加到对应DataServer的列表中
					blocksByDataServer[clientKey] = append(blocksByDataServer[clientKey], string(block.ID))
					dataServerAddress[clientKey] = replica.Address
				} else {
					// DataServer客户端不存在，可能已下线，跳过
					applog.Warn("DataServer客户端不存在，跳过删除",
						logger.String("dataserver_id", clientKey),
						logger.String("block_id", string(block.ID)))
				}
			}
		}

		// 向每个DataServer批量发送删除请求
		for dataServerID, blockIds := range blocksByDataServer {
			client := s.dnClients[dataServerID]
			address := dataServerAddress[dataServerID]

			deleteReq := &dataserver.DeleteBlockRequest{
				BlockId: blockIds,
			}

			// 异步发送批量删除请求，不阻塞主流程
			go func(address string, client dataserver.DataServerServiceClient, blockIds []string) {
				ctx := context.Background()
				resp, err := client.DeleteBlockLogically(ctx, deleteReq)
				if err != nil {
					applog.Error("向DataServer发送批量删除块请求失败",
						logger.String("dataserver_address", address),
						logger.Int("block_count", len(blockIds)),
						logger.Any("block_ids", blockIds),
						logger.Error(err))
				} else if resp.Status != dataserver.Status_SUCCESS {
					applog.Error("DataServer批量删除块失败",
						logger.String("dataserver_address", address),
						logger.Int("block_count", len(blockIds)),
						logger.Any("block_ids", blockIds),
						logger.Any("status", resp.Status))
				} else {
					applog.Info("DataServer批量删除块成功",
						logger.String("dataserver_address", address),
						logger.Int("block_count", len(blockIds)))
				}
			}(address, client, blockIds)
		}
	}

	applog.Info("删除成功")
	return &metaserver.DeleteResponse{Status: metaserver.Status_OK}, nil
}

// GetFileStats 获取文件或目录属性
func (s *MetaService) GetFileStats(ctx context.Context, req *metaserver.GetFileStatsRequest) (*metaserver.GetFileStatsResponse, error) {
	applog, namespace, path, err := s.preparePath("GetFileStats", req.Path)
	if err != nil {
		return &metaserver.GetFileStatsResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	fileAttr, err := s.stateManager.GetFileAttr(namespace, path)
	if err != nil {
		applog.Error("获取文件属性失败", logger.Error(err))
		return &metaserver.GetFileStatsResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	resp := &metaserver.GetFileStatsResponse{
		Status: metaserver.Status_OK,
		Stat:   fileAttrToProto(fileAttr),
	}

	applog.Info("获取文件属性成功", logger.Uint64("size", resp.Stat.Size))
	return resp, nil
}

// ListFileStats 列出目录内容
func (s *MetaService) ListFileStats(ctx context.Context, req *metaserver.ListFileStatsRequest) (*metaserver.ListFileStatsResponse, error) {
	applog, namespace, path, err := s.preparePath("ListFileStats", req.Path)
	if err != nil {
		return &metaserver.ListFileStatsResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	attrs, err := s.stateManager.ListDirectory(namespace, path)
	if err != nil {
		applog.Error("获取目录内容失败", logger.Error(err))
		return &metaserver.ListFileStatsResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	stats := make([]*metaserver.StatInfo, 0, len(attrs))
	for _, attr := range attrs {
		stats = append(stats, fileAttrToProto(attr))
	}

	resp := &metaserver.ListFileStatsResponse{
		Status: metaserver.Status_OK,
		Stats:  stats,
	}

	applog.Info("获取目录内容成功", logger.Int("count", len(stats)))
	return resp, nil
}

// =====================================================
// 2. 文件写入流程支持 (File Write Flow Support)
// =====================================================

// GetBlockWritePlan 获取数据块写入方案
func (s *MetaService) GetBlockWritePlan(ctx context.Context, req *metaserver.GetBlockWritePlanRequest) (*metaserver.GetBlockWritePlanResponse, error) {
	applog, namespace, path, err := s.preparePath("GetBlockWritePlan", req.Path)
	if err != nil {
		return &metaserver.GetBlockWritePlanResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}
	applog = applog.With(logger.Uint64("size", req.Size))

	// 获取写入方案
	plan, err := s.stateManager.GetWritePlan(namespace, path, req.Size)
	if err != nil {
		applog.Error("获取写入方案失败", logger.Error(err))
		return &metaserver.GetBlockWritePlanResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	// 根据写入计划类型返回相应响应
	switch plan.Type {
	case types.WritePlanType_CHUNKED:
		resp := &metaserver.GetBlockWritePlanResponse{
			Status:      metaserver.Status_OK,
			Plan:        writePlanToProto(plan),
			IsSmallFile: false,
		}
		applog.Info("获取大文件写入方案成功")
		return resp, nil
	case types.WritePlanType_INLINE:
		resp := &metaserver.GetBlockWritePlanResponse{
			Status:      metaserver.Status_OK,
			IsSmallFile: true,
		}
		applog.Info("获取小文件写入方案成功")
		return resp, nil
	default:
		applog.Error("未知的写入计划类型", logger.Int("type", int(plan.Type)))
		return &metaserver.GetBlockWritePlanResponse{Status: metaserver.Status_ERROR_UNKNOWN}, fmt.Errorf("未知的写入计划类型: %v", plan.Type)
	}
}

// CommitWrite 提交写入操作
func (s *MetaService) CommitWrite(ctx context.Context, req *metaserver.CommitWriteRequest) (*metaserver.CommitWriteResponse, error) {
	applog, namespace, path, err := s.preparePath("CommitWrite", req.Path)
	if err != nil {
		return &metaserver.CommitWriteResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}
	applog = applog.With(
		logger.Uint64("append_size", req.AppendSize),
		logger.Int("block_count", len(req.Blocks)),
	)

	dsInfos, err := s.etcdClient.GetAllDataServers(ctx)
	if err != nil {
		applog.Error("获取所有数据服务器信息失败", logger.Error(err))
		return &metaserver.CommitWriteResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	addressToDsInfo := make(map[string]*types.DataServerInfo) // address -> DataServerInfo
	for _, dsInfo := range dsInfos {
		addressToDsInfo[dsInfo.Address] = dsInfo
	}

	now := time.Now()
	writeCommitCmd := types.WriteCommitCommand{
		Namespace:  namespace,
		Path:       path,
		CommitTime: now,
		CommitBlocks: func() []types.CommitBlock {
			commitBlocks := make([]types.CommitBlock, 0, len(req.Blocks))
			for _, block := range req.Blocks {
				replicas := make([]*types.DataServerInfo, 0, len(block.Replicas))
				for _, r := range block.Replicas {
					if dsInfo, ok := addressToDsInfo[r.Address]; ok {
						replicas = append(replicas, dsInfo)
					} else {
						applog.Error("未找到对应的dataserver信息，跳过该副本")
					}
				}
				commitBlocks = append(commitBlocks, types.CommitBlock{
					BlockID:  types.BlockID(block.BlockId),
					Size:     block.Size,
					Checksum: block.Checksum,
					Replicas: replicas,
				})
			}
			return commitBlocks
		}(),
	}

	if err := s.proposeWithLog(applog, "提议写入提交命令失败", types.CommandWriteCommit, now, writeCommitCmd); err != nil {
		return &metaserver.CommitWriteResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	applog.Info("提交写入成功")
	return &metaserver.CommitWriteResponse{Status: metaserver.Status_OK}, nil
}

// WriteSmallFile 写入小文件（支持小文件优化）
func (s *MetaService) WriteSmallFile(ctx context.Context, req *metaserver.WriteSmallFileRequest) (*metaserver.WriteSmallFileResponse, error) {
	applog, namespace, path, err := s.preparePath("WriteSmallFile", req.Path)
	if err != nil {
		return &metaserver.WriteSmallFileResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}
	applog = applog.With(logger.Uint64("data_size", uint64(len(req.Data))))

	// 验证数据校验和
	calculatedChecksum := crc32.ChecksumIEEE(req.Data)
	if calculatedChecksum != req.Checksum {
		applog.Error("数据校验和验证失败",
			logger.Uint32("expected_checksum", req.Checksum),
			logger.Uint32("calculated_checksum", calculatedChecksum))
		return &metaserver.WriteSmallFileResponse{Status: metaserver.Status_ERROR_CHECKSUM_MISMATCH},
			fmt.Errorf("数据校验和验证失败: 期望 %d, 实际 %d", req.Checksum, calculatedChecksum)
	}

	now := time.Now()
	writeSmallFileCmd := types.WriteSmallFileCommand{
		Namespace: namespace,
		Path:      path,
		Data:      req.Data,
		WriteTime: now,
	}

	if err := s.proposeWithLog(applog, "提议写入小文件命令失败", types.CommandWriteSmallFile, now, writeSmallFileCmd); err != nil {
		return &metaserver.WriteSmallFileResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	applog.Info("小文件写入成功")
	return &metaserver.WriteSmallFileResponse{Status: metaserver.Status_OK}, nil
}

// =====================================================
// 3. 文件读取流程支持 (File Read Flow Support)
// =====================================================

// GetReadPlan 获取文件读取方案
func (s *MetaService) GetReadPlan(ctx context.Context, req *metaserver.GetReadPlanRequest) (*metaserver.GetReadPlanResponse, error) {
	applog, namespace, path, err := s.preparePath("GetReadPlan", req.Path)
	if err != nil {
		return &metaserver.GetReadPlanResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	// 获取读取方案
	readPlan, err := s.stateManager.GetReadPlan(namespace, path)
	if err != nil {
		applog.Error("获取读取方案失败", logger.Error(err))
		return &metaserver.GetReadPlanResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	// 构建响应
	response := &metaserver.GetReadPlanResponse{
		Status: metaserver.Status_OK,
	}

	if readPlan.IsSmallFile {
		// 小文件直接返回内联数据
		response.ReadResult = &metaserver.GetReadPlanResponse_InlineData{
			InlineData: readPlan.InlineData,
		}
	} else {
		// 大文件返回块位置信息
		blockPlans := make([]*metaserver.BlockReadPlan, 0, len(readPlan.BlockReadPlans))
		for _, plan := range readPlan.BlockReadPlans {
			// 转换副本位置信息
			locations := make([]*metaserver.DataServerInfo, 0, len(plan.Replicas))
			for _, r := range plan.Replicas {
				locations = append(locations, &metaserver.DataServerInfo{
					Address: r.Address,
				})
			}

			blockPlans = append(blockPlans, &metaserver.BlockReadPlan{
				BlockId:   string(plan.BlockID),
				Locations: locations,
				Checksum:  "", // 校验和由 DataServer 返回
			})
		}

		response.ReadResult = &metaserver.GetReadPlanResponse_LargeFilePlan{
			LargeFilePlan: &metaserver.BlockReadPlans{
				Blocks: blockPlans,
			},
		}
	}

	applog.Info("获取读取方案成功", logger.Bool("is_small_file", readPlan.IsSmallFile))
	return response, nil
}

// =====================================================
// 4. 其他辅助操作 (Other Auxiliary Operations)
// =====================================================

// GetClusterInfo 获取集群信息
func (s *MetaService) GetClusterInfo(ctx context.Context, req *metaserver.Empty) (*metaserver.ClusterInfoResponse, error) {
	applog := s.applog.With(logger.String("method", "GetClusterInfo"))

	// 构建DataServer信息
	dataServerProfiles := s.buildDataServerProfiles()

	// 获取MetaServer节点信息
	metaServerNodes, err := s.etcdClient.GetAllMetaServers(context.Background())
	if err != nil {
		applog.Error("获取MetaServer节点信息失败", logger.Error(err))
		return &metaserver.ClusterInfoResponse{Status: metaserver.Status_ERROR_UNKNOWN}, err
	}

	// 构建MetaServer信息
	leaderMetaServer, followerMetaServers := s.buildMetaServerInfo(metaServerNodes)

	applog.Info("获取集群信息成功")
	return &metaserver.ClusterInfoResponse{
		Status:           metaserver.Status_OK,
		DataServers:      dataServerProfiles,
		MasterMetaServer: leaderMetaServer,
		SlaveMetaServers: followerMetaServers,
	}, nil
}

// =====================================================
// 私有辅助方法 (Private Helper Methods)
// =====================================================

// buildDataServerProfiles 构建DataServer节点信息
func (s *MetaService) buildDataServerProfiles() []*metaserver.DataServerProfile {
	profiles := make([]*metaserver.DataServerProfile, 0)
	activeDataServers := s.stateManager.GetActiveDataServers()

	for _, dataServer := range activeDataServers {
		profiles = append(profiles, &metaserver.DataServerProfile{
			Address:       dataServer.Static.Address,
			TotalCapacity: dataServer.Static.Capacity,
			UseCapacity:   dataServer.Dynamic.GetUseCapacity(),
			BlockCount:    dataServer.Dynamic.GetBlockCount(),
		})
	}

	return profiles
}

// buildMetaServerInfo 构建MetaServer节点信息，返回leader和follower节点
func (s *MetaService) buildMetaServerInfo(metaServerNodes []*etcdclient.MetaServerInfo) (*metaserver.MetaServerInfo, []*metaserver.MetaServerInfo) {
	var leaderNode *metaserver.MetaServerInfo
	followerNodes := make([]*metaserver.MetaServerInfo, 0)

	for _, node := range metaServerNodes {
		if node.IsLeader {
			leaderNode = &metaserver.MetaServerInfo{
				Address: node.Address,
			}
		} else {
			followerNodes = append(followerNodes, &metaserver.MetaServerInfo{
				Address: node.Address,
			})
		}
	}

	return leaderNode, followerNodes
}

// preparePath 统一的路径解析与日志准备，减少重复代码
func (s *MetaService) preparePath(method string, fullPath string) (logger.Logger, string, string, error) {
	applog := s.applog.With(logger.String("method", method), logger.String("path", fullPath))
	namespace, subpath, err := s.splitNamespacePath(fullPath)
	if err != nil {
		applog.Error("无效的路径格式，必须为 {namespace}/{path}", logger.Error(err))
		return applog, "", "", ErrInvalidPathFormat
	}
	return applog, namespace, subpath, nil
}

// proposeWithLog 封装 propose + 统一错误日志
func (s *MetaService) proposeWithLog(applog logger.Logger, failureMsg string, cmdType types.CommandType, timestamp time.Time, payload interface{}) error {
	future := s.proposeCommand(cmdType, timestamp, payload)
	if future.Error != nil {
		applog.Error(failureMsg, logger.Error(future.Error))
		return future.Error
	}
	return nil
}

// proposeCommand 通过 Raft 提议命令
func (s *MetaService) proposeCommand(cmdType types.CommandType, timestamp time.Time, payload interface{}) raft.ApplyFuture {
	// 序列化 payload
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return raft.ApplyFuture{Error: fmt.Errorf("failed to marshal payload: %w", err)}
	}

	// 构建 Command
	cmd := types.Command{
		Type:      cmdType,
		Timestamp: timestamp,
		Payload:   payloadBytes,
	}

	// 通过 Raft 提议
	return s.raftNode.Propose(cmd)
}

// NOTE: 结构体到 proto 的转换函数已迁移到 convert.go (package service) 以集中管理与复用。

func (s *MetaService) Shutdown() error {
	// 目前没有需要清理的资源
	s.applog.Info("MetaService 已关闭")
	return nil
}

// 与客户端约定，所有传入的path格式均为{namespace}/{path}
func (s *MetaService) splitNamespacePath(path string) (namespace, subpath string, err error) {
	parts := strings.SplitN(path, "/", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("路径格式无效，必须为 {namespace}/{path}")
	}

	// 验证 namespace 不为空
	if parts[0] == "" {
		return "", "", fmt.Errorf("namespace 不能为空")
	}

	// 构造 subpath 并验证
	subpath = "/" + parts[1]
	// 验证路径是否为合法的、干净的 Linux 路径
	// 路径 / 是合法的
	// 路径中不能包含 // 或 .. 等非法/冗余的路径元素
	if subpath != "/" && filepath.Clean(subpath) != subpath {
		return "", "", fmt.Errorf("subpath '%s' 不是合法的路径", subpath)
	}

	return parts[0], subpath, nil
}

// updateDataServerClients 更新DataServer客户端映射
func (s *MetaService) updateDataServerClients(servers map[string]*types.DataServerInfo, applog logger.Logger) {
	// 创建新的客户端映射
	newClients := make(map[string]dataserver.DataServerServiceClient)

	// 为每个DataServer创建客户端连接
	for _, server := range servers {
		if server == nil || server.ID == "" || server.Address == "" {
			applog.Warn("跳过无效的DataServer", logger.Any("server", server))
			continue
		}

		// 检查是否已存在连接
		if existingClient, exists := s.dnClients[server.ID]; exists {
			// 复用现有连接
			newClients[server.ID] = existingClient
			continue
		}

		// 创建新的gRPC连接
		conn, err := grpc.Dial(server.Address, grpc.WithInsecure(), grpc.WithBlock())
		if err != nil {
			applog.Error("连接到DataServer失败",
				logger.String("server_id", server.ID),
				logger.String("address", server.Address),
				logger.Error(err))
			continue
		}

		// 创建客户端
		client := dataserver.NewDataServerServiceClient(conn)
		newClients[server.ID] = client

		applog.Info("成功连接到DataServer",
			logger.String("server_id", server.ID),
			logger.String("address", server.Address))
	}

	// 注意：这里不关闭连接，因为gRPC客户端接口无法直接获取底层连接
	// 连接会在系统关闭时统一清理

	// 原子更新客户端映射
	s.dnClients = newClients
}

// HandleLeaderChange 处理 leader 状态变化
// TODO: leader 键需要 keepalive
func (s *MetaService) HandleLeaderChange(isLeader bool) {
	applog := s.applog.With(logger.String("method", "handleLeaderChange"))

	if isLeader {
		// 节点成为 leader
		applog.Info("当前节点成为 leader")

		// 注册 leader 信息到 etcd
		ctx := context.Background()

		leaderInfo := etcdclient.LeaderInfo{
			ID:      s.raftNode.GetLeaderID(),
			Address: s.address,
		}

		// 使用 30 秒的 lease TTL
		leaseID, err := s.etcdClient.RegisterLeader(ctx, leaderInfo, etcdclient.DefaultLeaseTTL)
		if err != nil {
			applog.Error("注册 leader 信息到 etcd 失败", logger.Error(err))
			return
		}

		// 启动租约续约
		keepAliveChan, err := s.etcdClient.KeepAlive(ctx, leaseID)
		if err != nil {
			applog.Error("启动租约续约失败", logger.Error(err))
			return
		}

		go func() {
			for {
				select {
				case <-keepAliveChan:
					applog.Debug("leader 租约续约成功", logger.Any("lease_id", leaseID))
				case <-ctx.Done():
					applog.Info("停止租约续约", logger.Any("lease_id", leaseID))
					return
				}
			}
		}()

		applog.Info("成功注册 leader 信息到 etcd", logger.Any("lease_id", leaseID))
	} else {
		// 节点失去 leader 身份
		applog.Info("当前节点失去 leader 身份")

		// 从 etcd 中注销 leader 信息
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		err := s.etcdClient.UnregisterLeader(ctx)
		if err != nil {
			applog.Error("从 etcd 中注销 leader 信息失败", logger.Error(err))
			return
		}

		applog.Info("成功从 etcd 中注销 leader 信息")
	}
}

// updateDataServersState 更新 DataServer 状态的核心逻辑
func (s *MetaService) updateDataServersState(_ context.Context, activeDataServers map[string]*types.DataServerInfo, applog logger.Logger) {
	// 更新 DataServer 客户端映射
	s.updateDataServerClients(activeDataServers, applog)
	applog.Debug("成功更新 DataServer 客户端映射")

	// 获取当前状态机中已存在的 DataServer 信息
	existingDataServers := s.stateManager.GetActiveDataServers()

	// 构造 UpdateDataServersCommand 对象
	var serversMeta []*types.DataServerMetadata
	for _, server := range activeDataServers {
		// 如果 DataServer 已经存在于状态机中，则使用其当前的 UseCapacity 和 FileTotal 值
		if existingServer, ok := existingDataServers[server.ID]; ok {
			serversMeta = append(serversMeta, existingServer)
		} else {
			serversMeta = append(serversMeta, types.NewDataServerMetadata(server))
		}
	}

	// 调用 proposeWithLog 方法更新状态
	if s.raftNode.IsLeader() {
		cmd := types.UpdateDataServersCommand{
			ActiveServers: serversMeta,
			UpdateTime:    time.Now(),
		}
		future := s.proposeCommand(types.CommandUpdateDataServers, time.Now(), cmd)
		if future.Error != nil {
			applog.Error("提议更新 DataServer 状态失败", logger.Error(future.Error))
			return
		}
		updateResult, ok := future.Data.(*types.UpdateDataServerCommandResult)
		if !ok {
			applog.Info("提议更新 dataserver 状态成功，且未触发备份机制", logger.Int("server_count", len(serversMeta)))
			return
		}
		for _, blockToReplicate := range updateResult.BlocksToReplicate {
			dnClient, exists := s.dnClients[blockToReplicate.SourceDataServer.ID]
			if !exists {
				applog.Warn("触发备份机制但是不存在对应的源副本客户端", logger.String("dataserver_id", blockToReplicate.SourceDataServer.ID))
				continue
			}
			for _, targetDataServer := range blockToReplicate.TargetDataServers {
				if !exists {
					applog.Warn("触发备份机制但是不存在对应的目标副本客户端", logger.String("dataserver_id", targetDataServer.ID))
					continue
				}
				// 触发数据块复制
				resp, err := dnClient.ReplicateBlock(context.Background(), &dataserver.ReplicateBlockRequest{
					BlockId:       string(blockToReplicate.BlockID),
					TargetAddress: targetDataServer.Address,
				})
				if err != nil || resp.Status != dataserver.Status(metaserver.Status_OK) {
					applog.Error("触发数据块复制失败", logger.String("dataserver_id", targetDataServer.ID), logger.Error(err))
					continue
				}

				// 更新raft集群状态
				now := time.Now()
				addReplicaCmd := types.AddReplicaCommand{
					AddTime:  now,
					Replicas: []*types.ReplicaBlockInfo{blockToReplicate},
				}
				addReplicaFuture := s.proposeCommand(types.CommandAddReplica, now, addReplicaCmd)
				if addReplicaFuture.Error != nil {
					applog.Error("提交增加副本命令失败", logger.Error(addReplicaFuture.Error))
					continue
				}

				applog.Debug("数据块备份成功", logger.String("block_id", string(blockToReplicate.BlockID)),
					logger.String("source_dataserver", blockToReplicate.SourceDataServer.Address),
					logger.String("target_dataserver", targetDataServer.Address),
				)
			}
		}
		applog.Info("成功提议更新 DataServer 状态且触发备份机制", logger.Int("server_count", len(serversMeta)))
		return
	}

	applog.Info("成功更新 dataserver 状态", logger.Int("server_count", len(serversMeta)))
}

// StartDataServerWatcher 启动 dataserver 监控
func (s *MetaService) StartDataServerWatcher() {
	applog := s.applog.With(logger.String("method", "StartDataServerWatcher"))

	// 在后台 goroutine 中运行
	go func() {
		applog.Info("后台gogoroutine开始监控 DataServer 状态变化")
		// 创建一个用于监控的上下文
		ctx := context.Background()

		// 获取初始的 dataserver 列表
		activeDataServers, err := s.etcdClient.GetAllDataServers(ctx)
		applog.Debug("成功获取初始 dataserver 列表", logger.Any("servers", activeDataServers))
		if err != nil {
			applog.Error("获取初始 dataserver 列表失败", logger.Error(err))
			return
		}

		// 使用提取的方法更新 DataServer 状态
		s.updateDataServersState(ctx, activeDataServers, applog)

		// 开始监控 dataserver 键的变化
		watchChan := s.etcdClient.WatchDataServer(ctx)

		// 处理监控事件
		for watchResp := range watchChan {
			if watchResp.Err() != nil {
				applog.Error("监控 dataserver 键失败", logger.Error(watchResp.Err()))
				continue
			}

			for _, event := range watchResp.Events {
				if event.Type == mvccpb.PUT || event.Type == mvccpb.DELETE {
					// 当检测到变化时，从 etcd 获取当前所有活跃的 dataserver 信息
					activeDataServers, err := s.etcdClient.GetAllDataServers(ctx)
					if err != nil {
						applog.Error("获取活跃 dataserver 列表失败", logger.Error(err))
						continue
					}

					// 使用提取的方法更新 DataServer 状态
					s.updateDataServersState(ctx, activeDataServers, applog)
				}
			}
		}
	}()
	applog.Info("DataServer 监控已启动")
}

// Join 将一个新的节点加入到 Raft 集群中
func (s *MetaService) Join(nodeID string, addr string) error {
	applog := s.applog.With(logger.String("method", "Join"), logger.String("node_id", nodeID), logger.String("address", addr))
	if !s.raftNode.IsLeader() {
		applog.Warn("当前节点不是 Raft 集群的领导者，无法加入新节点")
		return raft.ErrNotLeader
	}

	err := s.raftNode.Join(nodeID, addr)
	if err != nil {
		applog.Error("加入 Raft 集群失败", logger.Error(err))
		return err
	}
	applog.Info("成功将节点加入 Raft 集群")
	return nil
}

// Remove 将一个节点从 Raft 集群中移除
func (s *MetaService) Remove(nodeID string) error {
	applog := s.applog.With(logger.String("method", "Remove"), logger.String("node_id", nodeID))
	if !s.raftNode.IsLeader() {
		applog.Warn("当前节点不是 Raft 集群的领导者，无法移除节点")
		return raft.ErrNotLeader
	}

	err := s.raftNode.Remove(nodeID)
	if err != nil {
		applog.Error("移除 Raft 集群节点失败", logger.Error(err))
		return err
	}
	applog.Info("成功移除 Raft 集群节点")
	return nil
}

// GetAllDataServersMeta 获取所有数据服务器的元数据
func (s *MetaService) GetAllDataServersMeta() []*types.DataServerMetadata {
	applog := s.applog.With(logger.String("method", "GetDataServersMeta"))

	// 获取状态机中的所有活跃 DataServer
	activeDataServers := s.stateManager.GetActiveDataServers()

	// 转换为元数据格式
	serversMeta := make([]*types.DataServerMetadata, 0, len(activeDataServers))
	for _, server := range activeDataServers {
		serversMeta = append(serversMeta, server.Copy())
	}

	applog.Debug("成功获取 DataServer 元数据", logger.Int("count", len(serversMeta)))
	return serversMeta
}

// GetAllBlockMeta 获取所有数据块的元数据
func (s *MetaService) GetAllBlockMeta() []*types.BlockMetadata {
	applog := s.applog.With(logger.String("method", "GetBlockMeta"))

	// 获取状态机中的所有数据块
	activeBlocks := s.stateManager.GetAllBlocks()

	// 转换为元数据格式
	blocksMeta := make([]*types.BlockMetadata, 0, len(activeBlocks))
	for _, block := range activeBlocks {
		blocksMeta = append(blocksMeta, block.Copy())
	}

	applog.Debug("成功获取 Block 元数据", logger.Int("count", len(blocksMeta)))
	return blocksMeta
}
