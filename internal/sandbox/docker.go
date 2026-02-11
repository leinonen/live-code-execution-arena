package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"

	"live-code-execution-area/internal/models"
)

const maxOutputBytes = 64 * 1024

type Sandbox struct {
	client  *client.Client
	image   string
	timeout time.Duration
	memLimit int64
	cpuQuota int64
}

func NewSandbox(imageName string, timeout time.Duration, memLimit, cpuQuota int64) (*Sandbox, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("failed to create docker client: %w", err)
	}

	log.Printf("pulling docker image %s...", imageName)
	reader, err := cli.ImagePull(context.Background(), imageName, image.PullOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to pull image %s: %w", imageName, err)
	}
	io.Copy(io.Discard, reader)
	reader.Close()
	log.Printf("image %s ready", imageName)

	return &Sandbox{
		client:   cli,
		image:    imageName,
		timeout:  timeout,
		memLimit: memLimit,
		cpuQuota: cpuQuota,
	}, nil
}

func (s *Sandbox) Execute(ctx context.Context, code string) (*models.ExecutionResult, error) {
	tmpDir, err := os.MkdirTemp("", "submission-*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temp dir: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	codePath := filepath.Join(tmpDir, "main.go")
	if err := os.WriteFile(codePath, []byte(code), 0444); err != nil {
		return nil, fmt.Errorf("failed to write code file: %w", err)
	}

	execCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	containerCfg := &container.Config{
		Image:           s.image,
		Cmd:             []string{"go", "run", "/code/main.go"},
		WorkingDir:      "/code",
		NetworkDisabled: true,
	}

	hostCfg := &container.HostConfig{
		NetworkMode: "none",
		Resources: container.Resources{
			Memory:   s.memLimit,
			CPUQuota: s.cpuQuota,
		},
		Mounts: []mount.Mount{
			{
				Type:     mount.TypeBind,
				Source:   tmpDir,
				Target:   "/code",
				ReadOnly: true,
			},
		},
	}

	resp, err := s.client.ContainerCreate(execCtx, containerCfg, hostCfg, nil, nil, "")
	if err != nil {
		return nil, fmt.Errorf("failed to create container: %w", err)
	}

	defer func() {
		removeCtx, removeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer removeCancel()
		s.client.ContainerRemove(removeCtx, resp.ID, container.RemoveOptions{Force: true})
	}()

	start := time.Now()

	if err := s.client.ContainerStart(execCtx, resp.ID, container.StartOptions{}); err != nil {
		return nil, fmt.Errorf("failed to start container: %w", err)
	}

	statusCh, errCh := s.client.ContainerWait(execCtx, resp.ID, container.WaitConditionNotRunning)

	var result models.ExecutionResult

	select {
	case err := <-errCh:
		if err != nil {
			if execCtx.Err() == context.DeadlineExceeded {
				killCtx, killCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer killCancel()
				s.client.ContainerKill(killCtx, resp.ID, "KILL")
				result.TimedOut = true
				result.ExecTimeMs = time.Since(start).Milliseconds()
				return &result, nil
			}
			return nil, fmt.Errorf("error waiting for container: %w", err)
		}
	case status := <-statusCh:
		result.ExitCode = int(status.StatusCode)
	}

	result.ExecTimeMs = time.Since(start).Milliseconds()

	logReader, err := s.client.ContainerLogs(context.Background(), resp.ID, container.LogsOptions{
		ShowStdout: true,
		ShowStderr: true,
	})
	if err != nil {
		return &result, nil
	}
	defer logReader.Close()

	var stdoutBuf, stderrBuf bytes.Buffer
	stdcopy.StdCopy(&stdoutBuf, &stderrBuf, logReader)

	result.Stdout = truncate(stdoutBuf.String(), maxOutputBytes)
	result.Stderr = truncate(stderrBuf.String(), maxOutputBytes)

	return &result, nil
}

func truncate(s string, max int) string {
	if len(s) > max {
		return s[:max] + "\n... [output truncated]"
	}
	return s
}
