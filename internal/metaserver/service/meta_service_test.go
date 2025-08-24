package service

import (
	"testing"
)

func TestSplitNamespacePath(t *testing.T) {
	// 创建一个 MetaService 实例，因为 splitNamespacePath 是其方法
	// 我们不需要实际的依赖项，因为这个方法不使用它们
	s := &MetaService{}

	tests := []struct {
		name          string
		inputPath     string
		expectedNS    string
		expectedSub   string
		expectError   bool
	}{
		// 合法路径
		{
			name:        "普通路径",
			inputPath:   "my-namespace/a/b",
			expectedNS:  "my-namespace",
			expectedSub: "/a/b",
			expectError: false,
		},
		{
			name:        "根目录",
			inputPath:   "my-namespace/",
			expectedNS:  "my-namespace",
			expectedSub: "/",
			expectError: false,
		},
		{
			name:        "单个文件",
			inputPath:   "namespace1/singlefile",
			expectedNS:  "namespace1",
			expectedSub: "/singlefile",
			expectError: false,
		},
		// 非法路径格式
		{
			name:        "缺少斜杠",
			inputPath:   "noconfig",
			expectedNS:  "",
			expectedSub: "",
			expectError: true,
		},
		{
			name:        "空字符串",
			inputPath:   "",
			expectedNS:  "",
			expectedSub: "",
			expectError: true,
		},
		// 非法 Namespace
		{
			name:        "Namespace 为空",
			inputPath:   "/a/b",
			expectedNS:  "",
			expectedSub: "",
			expectError: true,
		},
		// 非法 Subpath
		{
			name:        "包含双斜杠",
			inputPath:   "my-namespace//a",
			expectedNS:  "",
			expectedSub: "",
			expectError: true,
		},
		{
			name:        "包含 ..",
			inputPath:   "my-namespace/a/../b",
			expectedNS:  "",
			expectedSub: "",
			expectError: true,
		},
		{
			name:        "包含 .",
			inputPath:   "my-namespace/a/./b",
			expectedNS:  "",
			expectedSub: "",
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			namespace, subpath, err := s.splitNamespacePath(tt.inputPath)

			// 检查是否预期错误
			if tt.expectError {
				if err == nil {
					t.Errorf("预期错误但没有错误，输入: %s", tt.inputPath)
				}
				return
			}

			// 如果不预期错误，但出现了错误
			if err != nil {
				t.Errorf("未预期的错误: %v，输入: %s", err, tt.inputPath)
				return
			}

			// 检查 namespace 和 subpath 是否正确
			if namespace != tt.expectedNS {
				t.Errorf("namespace 不匹配，期望: %s，实际: %s", tt.expectedNS, namespace)
			}
			if subpath != tt.expectedSub {
				t.Errorf("subpath 不匹配，期望: %s，实际: %s", tt.expectedSub, subpath)
			}
		})
	}
}