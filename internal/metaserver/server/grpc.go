package server

import (
	"context"
	"minfs/gen/metaserver"
	"minfs/internal/metaserver/service"
	"minfs/pkg/logger"
)

// Server 是 gRPC 服务端的实现
type Server struct {
	metaserver.UnimplementedMetaServerServiceServer
	metaService *service.MetaService
}

// NewServer 创建一个新的 Server 实例
func NewServer(metaService *service.MetaService, applog logger.Logger) *Server {
	return &Server{
		metaService: metaService,
	}
}

// CreateNamespace 实现 gRPC 方法
func (s *Server) CreateNamespace(ctx context.Context, req *metaserver.CreateNamespaceRequest) (*metaserver.CreateNamespaceResponse, error) {
	return s.metaService.CreateNamespace(ctx, req)
}

// Mkdir 实现 gRPC 方法
func (s *Server) Mkdir(ctx context.Context, req *metaserver.MkdirRequest) (*metaserver.MkdirResponse, error) {
	return s.metaService.Mkdir(ctx, req)
}

// CreateFile 实现 gRPC 方法
func (s *Server) CreateFile(ctx context.Context, req *metaserver.CreateFileRequest) (*metaserver.CreateFileResponse, error) {
	return s.metaService.CreateFile(ctx, req)
}

// Delete 实现 gRPC 方法
func (s *Server) Delete(ctx context.Context, req *metaserver.DeleteRequest) (*metaserver.DeleteResponse, error) {
	return s.metaService.Delete(ctx, req)
}

// GetFileStats 实现 gRPC 方法
func (s *Server) GetFileStats(ctx context.Context, req *metaserver.GetFileStatsRequest) (*metaserver.GetFileStatsResponse, error) {
	return s.metaService.GetFileStats(ctx, req)
}

// ListFileStats 实现 gRPC 方法
func (s *Server) ListFileStats(ctx context.Context, req *metaserver.ListFileStatsRequest) (*metaserver.ListFileStatsResponse, error) {
	return s.metaService.ListFileStats(ctx, req)
}

// GetBlockWritePlan 实现 gRPC 方法
func (s *Server) GetBlockWritePlan(ctx context.Context, req *metaserver.GetBlockWritePlanRequest) (*metaserver.GetBlockWritePlanResponse, error) {
	return s.metaService.GetBlockWritePlan(ctx, req)
}

// CommitWrite 实现 gRPC 方法
func (s *Server) CommitWrite(ctx context.Context, req *metaserver.CommitWriteRequest) (*metaserver.CommitWriteResponse, error) {
	return s.metaService.CommitWrite(ctx, req)
}

// WriteSmallFile 实现 gRPC 方法
func (s *Server) WriteSmallFile(ctx context.Context, req *metaserver.WriteSmallFileRequest) (*metaserver.WriteSmallFileResponse, error) {
	return s.metaService.WriteSmallFile(ctx, req)
}

// GetReadPlan 实现 gRPC 方法
func (s *Server) GetReadPlan(ctx context.Context, req *metaserver.GetReadPlanRequest) (*metaserver.GetReadPlanResponse, error) {
	return s.metaService.GetReadPlan(ctx, req)
}

// GetClusterInfo 实现 gRPC 方法
func (s *Server) GetClusterInfo(ctx context.Context, req *metaserver.Empty) (*metaserver.ClusterInfoResponse, error) {
	return s.metaService.GetClusterInfo(ctx, req)
}
