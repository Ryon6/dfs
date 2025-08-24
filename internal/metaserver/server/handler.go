package server

import (
	"net/http"
	"strings"

	"google.golang.org/grpc"
)

type CombineHandler struct {
	httpMux    *http.ServeMux
	grpcServer *grpc.Server
}

// NewCombineHandler creates a new CombineHandler instance
func NewCombineHandler(grpcServer *grpc.Server, httpServer *HTTPServer) *CombineHandler {
	// 创建HTTP路由
	mux := http.NewServeMux()
	
	// 注册路由
	mux.HandleFunc("POST /join/{node_id}", httpServer.JoinHandler)
	mux.HandleFunc("DELETE /remove/{node_id}", httpServer.RemoveHandler)
	mux.HandleFunc("GET /blocks", httpServer.GetAllBlockMetaHandler)
	mux.HandleFunc("GET /dataservers", httpServer.GetAllDataServerMetaHandler)
	
	return &CombineHandler{
		httpMux:    mux,
		grpcServer: grpcServer,
	}
}

// ServeHTTP implements the http.Handler interface
func (h *CombineHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
		h.grpcServer.ServeHTTP(w, r)
	} else {
		h.httpMux.ServeHTTP(w, r)
	}
}
