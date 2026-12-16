package libpod

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const helperName = "testcontainers-libpod-cleanup-v1"

// Re-exec the exact running binary, including when go test or go run has
// unlinked it. ExtraFiles avoids SIGPIPE terminating the helper on lost ACKs.
func init() {
	if len(os.Args) == 2 && os.Args[0] == helperName {
		input := os.NewFile(3, "commands")
		output := os.NewFile(4, "replies")
		syscall.CloseOnExec(3)
		syscall.CloseOnExec(4)
		if err := serve(os.Args[1], input, output); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
}

func (s *session) start(socket string) error {
	read, writer, err := os.Pipe()
	if err != nil {
		return err
	}
	defer read.Close()
	reader, write, err := os.Pipe()
	if err != nil {
		writer.Close()
		return err
	}
	defer write.Close()
	cmd := exec.Command("/proc/self/exe", socket)
	cmd.Args[0] = helperName
	cmd.ExtraFiles = []*os.File{read, write}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err = cmd.Start(); err != nil {
		writer.Close()
		reader.Close()
		return err
	}
	// The helper must observe EOF even if its parent exits while awaiting readiness.
	_ = read.Close()
	_ = write.Close()
	go func() { _ = cmd.Wait(); close(s.done) }()
	s.writer, s.reader, s.replies = writer, reader, json.NewDecoder(reader)
	var ready reply
	err = reader.SetReadDeadline(time.Now().Add(15 * time.Second))
	if err == nil {
		err = s.replies.Decode(&ready)
	}
	if err == nil && ready.Error != "" {
		err = errors.New(ready.Error)
	}
	if err == nil && ready.Resource.Session == "" {
		err = errors.New("missing helper readiness")
	}
	if err != nil {
		s.close()
	}
	return err
}

func serve(socket string, input, output *os.File) error {
	ctx := context.Background()
	send := json.NewEncoder(output)
	client, err := connect(ctx, socket)
	if err != nil {
		_ = send.Encode(reply{Error: err.Error()})
		return err
	}
	owner := newOwner(client)
	if err = send.Encode(reply{Resource: Resource{Session: owner.id}}); err != nil {
		return err
	}
	commands := make(chan command)
	go func() {
		defer close(commands)
		scanner := bufio.NewScanner(input)
		scanner.Buffer(nil, 9<<20)
		for scanner.Scan() {
			var cmd command
			if json.Unmarshal(scanner.Bytes(), &cmd) != nil {
				return
			}
			commands <- cmd
		}
	}()
	retry := time.NewTicker(time.Second)
	defer retry.Stop()
	for {
		select {
		case cmd, ok := <-commands:
			if !ok {
				return owner.cleanup()
			}
			result := owner.execute(cmd)
			if err := send.Encode(result); err != nil {
				return owner.cleanup()
			}
		case <-retry.C:
			owner.reconcile()
		}
	}
}
