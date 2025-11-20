package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	"grpcfileserver/pkg/pb"
)

func main() {
	addr := flag.String("addr", "localhost:50051", "server addr")
	filePath := flag.String("file", "", "file to upload")
	download := flag.String("download", "", "remote filename to download")
	outPath := flag.String("out", "", "output path for downloaded file (optional)")
	cert := flag.String("cert", "", "tls cert file (optional)")
	flag.Parse()

	if *filePath == "" && *download == "" {
		fmt.Println("please specify -file (upload) or -download (download)")
		return
	}

	var opts []grpc.DialOption
	if *cert != "" {
		creds, err := credentials.NewClientTLSFromFile(*cert, "")
		if err != nil {
			fmt.Printf("tls load: %v\n", err)
			return
		}
		opts = append(opts, grpc.WithTransportCredentials(creds))
	} else {
		opts = append(opts, grpc.WithInsecure())
	}

	conn, err := grpc.Dial(*addr, opts...)
	if err != nil {
		fmt.Printf("dial: %v\n", err)
		return
	}
	defer conn.Close()

	client := pb.NewFileServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// metadata token
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer your-token-here")

	// 如果指定了下载，执行下载流程并退出
	if *download != "" {
		// output path
		out := *outPath
		if out == "" {
			out = filepath.Base(*download)
		}

		stream, err := client.Download(ctx, &pb.DownloadRequest{Filename: *download})
		if err != nil {
			fmt.Printf("download start: %v\n", err)
			return
		}

		// 创建输出文件（覆盖）
		of, err := os.Create(out)
		if err != nil {
			fmt.Printf("create out file: %v\n", err)
			return
		}
		defer of.Close()

		var expectedSize uint64
		for {
			resp, rerr := stream.Recv()
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				fmt.Printf("receive chunk: %v\n", rerr)
				return
			}

			switch p := resp.Payload.(type) {
			case *pb.DownloadResponse_Info:
				if p.Info != nil {
					expectedSize = p.Info.Filesize
					fmt.Printf("downloading %s (%d bytes) -> %s\n", p.Info.Filename, p.Info.Filesize, out)
				}
			case *pb.DownloadResponse_Chunk:
				if len(p.Chunk) > 0 {
					if _, werr := of.Write(p.Chunk); werr != nil {
						fmt.Printf("write out: %v\n", werr)
						return
					}
				}
			default:
				// ignore
			}
		}

		// 可选：校验大小
		if expectedSize != 0 {
			if st, serr := of.Stat(); serr == nil {
				if uint64(st.Size()) != expectedSize {
					fmt.Printf("warning: downloaded size mismatch: expected %d got %d\n", expectedSize, st.Size())
				}
			}
		}

		fmt.Printf("download complete: %s\n", out)
		return
	}

	// 否则执行上传流程
	stream, err := client.Upload(ctx)
	if err != nil {
		fmt.Printf("upload start: %v\n", err)
		return
	}

	// send FileInfo first
	fi, err := os.Stat(*filePath)
	if err != nil {
		fmt.Printf("stat: %v\n", err)
		return
	}
	if err := stream.Send(&pb.UploadRequest{
		Payload: &pb.UploadRequest_Info{
			Info: &pb.FileInfo{
				Filename: filepath.Base(*filePath),
				Filesize: uint64(fi.Size()),
			},
		},
	}); err != nil {
		fmt.Printf("send info: %v\n", err)
		return
	}

	f, err := os.Open(*filePath)
	if err != nil {
		fmt.Printf("open: %v\n", err)
		return
	}
	defer f.Close()

	buf := make([]byte, 64*1024)
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			if sendErr := stream.Send(&pb.UploadRequest{
				Payload: &pb.UploadRequest_Chunk{
					Chunk: buf[:n],
				},
			}); sendErr != nil {
				fmt.Printf("send chunk: %v\n", sendErr)
				return
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			fmt.Printf("read file: %v\n", rerr)
			return
		}
	}

	resp, cerr := stream.CloseAndRecv()
	if cerr != nil {
		fmt.Printf("close_recv: %v\n", cerr)
		return
	}
	fmt.Printf("upload result: ok=%v message=%s sha256=%s\n", resp.Ok, resp.Message, resp.Sha256)
}
