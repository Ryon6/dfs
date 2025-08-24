package server

import (
	"encoding/json"
	"minfs/internal/metaserver/service"
	"minfs/pkg/logger"

	"net/http"
)

type HTTPServer struct {
	service *service.MetaService
	applog  logger.Logger
}

func NewHTTPServer(service *service.MetaService, applog logger.Logger) *HTTPServer {
	return &HTTPServer{
		service: service,
		applog:  applog.With(logger.String("component", "http-server")),
	}
}

// JoinRequest represents the request body for joining a node
type JoinRequest struct {
	Address string `json:"address"`
}

// POST /join/:node_id 调用service.Join方法加入Raft集群
func (h *HTTPServer) JoinHandler(w http.ResponseWriter, r *http.Request) {
	// 获取node_id参数
	nodeID := r.PathValue("node_id")
	if nodeID == "" {
		http.Error(w, "node_id is required", http.StatusBadRequest)
		return
	}

	// 解析请求体
	var req JoinRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	// 调用service.Join方法
	if err := h.service.Join(nodeID, req.Address); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// 返回成功响应
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Node joined successfully"))
}

// DELETE /remove/:node_id 调用service.Remove方法从Raft集群中移除节点
func (h *HTTPServer) RemoveHandler(w http.ResponseWriter, r *http.Request) {
	// 获取node_id参数
	nodeID := r.PathValue("node_id")
	if nodeID == "" {
		http.Error(w, "node_id is required", http.StatusBadRequest)
		return
	}

	// 调用service.Remove方法
	if err := h.service.Remove(nodeID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// 返回成功响应
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Node removed successfully"))
}

// GET /blocks 调用service.GetAllBlockMeta方法获取所有数据块信息
func (h *HTTPServer) GetAllBlockMetaHandler(w http.ResponseWriter, r *http.Request) {
	// 调用service.GetAllBlockMeta方法
	blocks := h.service.GetAllBlockMeta()

	// 设置响应头
	w.Header().Set("Content-Type", "application/json")

	// 返回JSON响应
	if err := json.NewEncoder(w).Encode(blocks); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}

// GET /dataservers 调用service.GetAllDataServerMeta方法获取所有数据服务器信息
func (h *HTTPServer) GetAllDataServerMetaHandler(w http.ResponseWriter, r *http.Request) {
	// 调用service.GetAllDataServerMeta方法
	dataservers := h.service.GetAllDataServersMeta()

	// 设置响应头
	w.Header().Set("Content-Type", "application/json")

	// 返回JSON响应
	if err := json.NewEncoder(w).Encode(dataservers); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}
