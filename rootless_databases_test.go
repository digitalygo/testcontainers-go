//go:build ci_rootless_databases

package testcontainers_test

import (
	"context"
	testcontainers "github.com/testcontainers/testcontainers-go"
	"os"
	"os/exec"
	"testing"
)

func TestExternalDbSmoke(t *testing.T) {
	ctx := context.Background()
	k, p := os.Getenv("TC_DB_KIND"), os.Getenv("TC_DB_PORT")
	req := testcontainers.ContainerRequest{Image: os.Getenv("TC_DB_IMAGE"), Name: os.Getenv("TC_DB_NAME"), ExposedPorts: []string{p + "/tcp"}}
	if k == "redis" {
		req.Cmd = []string{"redis-server", "--requirepass", os.Getenv("TC_DB_SECRET")}
	} else {
		req.Env = map[string]string{"POSTGRES_USER": "smokeuser", "POSTGRES_DB": "smokedb", "POSTGRES_PASSWORD": os.Getenv("TC_DB_SECRET")}
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
	if err != nil {
		t.Fatal(err)
	}
	testcontainers.CleanupContainer(t, c)
	port, err := c.MappedPort(ctx, p+"/tcp")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Getenv("TC_DB_PY"), os.Getenv("TC_DB_PROBE"), k, port.Port())
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
