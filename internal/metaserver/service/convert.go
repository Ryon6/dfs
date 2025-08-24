package service

import (
	"minfs/gen/metaserver"
	"minfs/internal/metaserver/types"
)

// fileAttrToProto 将内部 FileAttr 转换为 proto.StatInfo
func fileAttrToProto(attr *types.FileAttr) *metaserver.StatInfo {
	if attr == nil {
		return nil
	}
	var fileType metaserver.FileType
	switch attr.Type {
	case types.InodeTypeFile:
		fileType = metaserver.FileType_FILE
	case types.InodeTypeDirectory:
		fileType = metaserver.FileType_DIRECTORY
	case types.InodeTypeVolume:
		fileType = metaserver.FileType_VOLUME
	default:
		fileType = metaserver.FileType_UNKNOWN
	}

	return &metaserver.StatInfo{
		PathInfo: &metaserver.PathInfo{
			Namespace: attr.Namespace,
			Path:      attr.Path,
		},
		Type:    fileType,
		Size:    attr.Size,
		ModTime: attr.ModifyTime.Unix(),
	}
}

// writePlanToProto 将内部 WritePlan 转换为 []*proto.BlockWritePlan
func writePlanToProto(plan *types.WritePlan) []*metaserver.BlockWritePlan {
	if plan == nil || len(plan.BlockPlans) == 0 {
		return nil
	}
	result := make([]*metaserver.BlockWritePlan, 0, len(plan.BlockPlans))
	for _, bp := range plan.BlockPlans {
		replicas := make([]*metaserver.DataServerInfo, 0, len(bp.Replicas))
		for _, r := range bp.Replicas {
			if r == nil {
				continue
			}
			replicas = append(replicas, &metaserver.DataServerInfo{Address: r.Address})
		}
		result = append(result, &metaserver.BlockWritePlan{
			BlockId:  string(bp.BlockID),
			Replicas: replicas,
			Length:   bp.Length,
			Offset:   bp.Offset,
		})
	}
	return result
}
