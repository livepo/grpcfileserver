package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"grpcfileserver/pkg/pb"
)

type server struct {
	pb.UnimplementedFileServiceServer
	baseDir string
}

func (s *server) Upload(stream pb.FileService_UploadServer) error {
	// 可选：从 metadata 中获取 token
	if md, ok := metadata.FromIncomingContext(stream.Context()); ok {
		if toks := md.Get("authorization"); len(toks) > 0 {
			_ = toks[0] // 这里可以校验 token
		}
	}

	var filename string
	var filesize uint64
	tmpFile := ""
	fh, err := os.CreateTemp(s.baseDir, "upload-*")
	if err != nil {
		return fmt.Errorf("create temp: %w", err)
	}
	tmpFile = fh.Name()

	// cleanup helper: close file handle (if open) and remove temp file
	cleanup := func() {
		if fh != nil {
			_ = fh.Close()
			fh = nil
		}
		if tmpFile != "" {
			_ = os.Remove(tmpFile)
		}
	}

	hasher := sha256.New()
	var received uint64

	first := true

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			// 结束
			break
		}
		if err != nil {
			cleanup()
			return err
		}

		switch p := req.Payload.(type) {
		case *pb.UploadRequest_Info:
			if !first {
				cleanup()
				return errors.New("FileInfo must be sent as first message")
			}
			filename = filepath.Base(p.Info.Filename) // 防止路径穿越
			filesize = p.Info.Filesize
			first = false
		case *pb.UploadRequest_Chunk:
			n, werr := fh.Write(p.Chunk)
			if werr != nil {
				cleanup()
				return werr
			}
			received += uint64(n)
			if _, herr := hasher.Write(p.Chunk); herr != nil {
				cleanup()
				return herr
			}
		default:
			// ignore
		}
	}

	// 校验大小（可选）
	if filesize != 0 && filesize != received {
		cleanup()
		return stream.SendAndClose(&pb.UploadResponse{
			Ok:      false,
			Message: fmt.Sprintf("size mismatch: declared %d but got %d", filesize, received),
		})
	}

	sha := hex.EncodeToString(hasher.Sum(nil))

	// 关闭临时文件句柄（Windows 上无法重命名正在打开的文件）
	if fh != nil {
		_ = fh.Close()
		fh = nil
	}

	// 将临时文件移动到最终位置（覆盖或重命名策略视需求）
	finalPath := filepath.Join(s.baseDir, filename)
	if err := os.Rename(tmpFile, finalPath); err != nil {
		// 在 Windows 上如果目标已存在，尝试先删除目标再重试
		if removeErr := os.Remove(finalPath); removeErr == nil {
			if err2 := os.Rename(tmpFile, finalPath); err2 != nil {
				return stream.SendAndClose(&pb.UploadResponse{
					Ok:      false,
					Message: fmt.Sprintf("move failed after remove: %v", err2),
				})
			}
		} else {
			// 若移动失败且无法删除目标，返回错误
			return stream.SendAndClose(&pb.UploadResponse{
				Ok:      false,
				Message: fmt.Sprintf("move failed: %v", err),
			})
		}
	}

	// 返回结果
	return stream.SendAndClose(&pb.UploadResponse{
		Ok:      true,
		Message: "upload success",
		Sha256:  sha,
	})
}

func (s *server) Download(req *pb.DownloadRequest, stream pb.FileService_DownloadServer) error {
	// 防止路径穿越
	filename := filepath.Base(req.GetFilename())
	if filename == "" {
		return status.Errorf(codes.InvalidArgument, "filename required")
	}

	full := filepath.Join(s.baseDir, filename)
	f, err := os.Open(full)
	if err != nil {
		if os.IsNotExist(err) {
			return status.Errorf(codes.NotFound, "file not found")
		}
		return status.Errorf(codes.Internal, "open failed: %v", err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return status.Errorf(codes.Internal, "stat failed: %v", err)
	}

	// 作为第一个消息发送文件信息
	if err := stream.Send(&pb.DownloadResponse{
		Payload: &pb.DownloadResponse_Info{
			Info: &pb.FileInfo{
				Filename: filename,
				Filesize: uint64(fi.Size()),
			},
		},
	}); err != nil {
		return err
	}

	// 发送文件分片
	buf := make([]byte, 64*1024)
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			if err := stream.Send(&pb.DownloadResponse{
				Payload: &pb.DownloadResponse_Chunk{Chunk: buf[:n]},
			}); err != nil {
				return err
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return status.Errorf(codes.Internal, "read failed: %v", rerr)
		}
	}
	return nil
}

func main() {
	addr := flag.String("addr", "[::]:50051", "listen address (supports IPv6, e.g. [::]:50051)")
	cert := flag.String("cert", "", "tls cert file (optional)")
	key := flag.String("key", "", "tls key file (optional)")
	baseDir := flag.String("dir", "./uploads", "base dir to store files")
	flag.Parse()

	if err := os.MkdirAll(*baseDir, 0755); err != nil {
		fmt.Printf("mkdir error: %v\n", err)
		return
	}

	var opts []grpc.ServerOption
	if *cert != "" && *key != "" {
		creds, err := credentials.NewServerTLSFromFile(*cert, *key)
		if err != nil {
			fmt.Printf("tls load: %v\n", err)
			return
		}
		opts = append(opts, grpc.Creds(creds))
	}

	grpcServer := grpc.NewServer(opts...)
	pb.RegisterFileServiceServer(grpcServer, &server{baseDir: *baseDir})

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Printf("listen error: %v\n", err)
		return
	}
	fmt.Printf("grpc server listening on %s\n", lis.Addr().String())
	if err := grpcServer.Serve(lis); err != nil {
		fmt.Printf("serve error: %v\n", err)
	}
}
