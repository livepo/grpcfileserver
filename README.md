# 基于grpc流式传输的文件服务器，用于绕过安全软件扫描

## 上传
go run cmd/client/main.go -addr "server:50051" -file README.md

## 下载
go run cmd/client/main.go -addr "server:50051" -download "remote.txt" -out "./local.txt"