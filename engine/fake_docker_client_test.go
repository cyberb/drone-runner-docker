package engine

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/volume"
	"github.com/docker/docker/client"
	"github.com/docker/docker/errdefs"
)

var errInStream = fmt.Errorf("net/http: TLS handshake timeout")

type fakeDockerClient struct {
	client.APIClient
	pullErrs []error
	pulls    []string
	missing  map[string]bool
	networks []string
}

func (c *fakeDockerClient) ImagePull(ctx context.Context, ref string, options types.ImagePullOptions) (io.ReadCloser, error) {
	c.pulls = append(c.pulls, ref)
	if len(c.pullErrs) > 0 {
		err := c.pullErrs[0]
		c.pullErrs = c.pullErrs[1:]
		if err == errInStream {
			return io.NopCloser(strings.NewReader(`{"status":"Pulling fs layer","id":"a"}` + "\n" + `{"errorDetail":{"message":"` + err.Error() + `"}}`)), nil
		}
		if err != nil {
			return nil, err
		}
	}
	delete(c.missing, ref)
	return io.NopCloser(strings.NewReader(`{"status":"Downloaded newer image for ` + ref + `"}`)), nil
}

func (c *fakeDockerClient) ImageInspectWithRaw(ctx context.Context, ref string) (types.ImageInspect, []byte, error) {
	if c.missing[ref] {
		return types.ImageInspect{}, nil, errdefs.NotFound(fmt.Errorf("No such image: %s", ref))
	}
	return types.ImageInspect{ID: ref}, nil, nil
}

func (c *fakeDockerClient) VolumeCreate(ctx context.Context, options volume.CreateOptions) (volume.Volume, error) {
	return volume.Volume{Name: options.Name}, nil
}

func (c *fakeDockerClient) NetworkCreate(ctx context.Context, name string, options types.NetworkCreate) (types.NetworkCreateResponse, error) {
	c.networks = append(c.networks, name)
	return types.NetworkCreateResponse{ID: name}, nil
}
