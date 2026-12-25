package engine

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/errdefs"
)

func newTestEngine(c *fakeDockerClient) *Docker {
	return &Docker{client: c, pullBackoff: time.Millisecond}
}

func TestPull_RetriesUntilThePullSucceeds(t *testing.T) {
	c := &fakeDockerClient{pullErrs: []error{fmt.Errorf("Get \"https://registry-1.docker.io/v2/\": net/http: TLS handshake timeout"), errInStream}}
	var out bytes.Buffer
	err := newTestEngine(c).pull(context.Background(), &Step{Image: "redirect-test"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.pulls) != 3 {
		t.Fatalf("want 3 pulls, got %d", len(c.pulls))
	}
	if strings.Count(out.String(), "retrying") != 2 {
		t.Fatalf("want 2 retry lines in the step log, got %q", out.String())
	}
}

func TestPull_GivesUpAfterTheLastAttempt(t *testing.T) {
	var errs []error
	for i := 0; i < pullAttempts+1; i++ {
		errs = append(errs, errInStream)
	}
	c := &fakeDockerClient{pullErrs: errs}
	err := newTestEngine(c).pull(context.Background(), &Step{Image: "redirect-test"}, &bytes.Buffer{})
	if err == nil || err.Error() != errInStream.Error() {
		t.Fatalf("want %q, got %v", errInStream, err)
	}
	if len(c.pulls) != pullAttempts {
		t.Fatalf("want %d pulls, got %d", pullAttempts, len(c.pulls))
	}
}

func TestPull_DoesNotRetryAMissingImage(t *testing.T) {
	c := &fakeDockerClient{pullErrs: []error{errdefs.NotFound(fmt.Errorf("manifest unknown"))}}
	err := newTestEngine(c).pull(context.Background(), &Step{Image: "redirect-test:nope"}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("want an error")
	}
	if len(c.pulls) != 1 {
		t.Fatalf("want 1 pull, got %d", len(c.pulls))
	}
}

func TestPull_StopsWhenTheContextIsCancelled(t *testing.T) {
	c := &fakeDockerClient{pullErrs: []error{errInStream, errInStream}}
	e := newTestEngine(c)
	e.pullBackoff = time.Hour
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	err := e.pull(ctx, &Step{Image: "redirect-test"}, &bytes.Buffer{})
	if err != context.DeadlineExceeded {
		t.Fatalf("want %v, got %v", context.DeadlineExceeded, err)
	}
	if len(c.pulls) != 1 {
		t.Fatalf("want 1 pull, got %d", len(c.pulls))
	}
}

func TestSetup_PullsServiceImagesBeforeAnyStepRuns(t *testing.T) {
	c := &fakeDockerClient{
		pullErrs: []error{errInStream},
		missing:  map[string]bool{"bootstrap:26.12.02": true, "golang:1.27.3": true},
	}
	latest := &Step{Name: "api.redirect", Image: "redirect-test", Detach: true}
	pinned := &Step{Name: "trixie", Image: "bootstrap:26.12.02", Detach: true}
	present := &Step{Name: "relay", Image: "frps:0.61.1", Detach: true}
	build := &Step{Name: "build", Image: "golang:1.27.3"}
	spec := &Spec{Steps: []*Step{latest, pinned, present, build}, Network: Network{ID: "net"}}
	if err := newTestEngine(c).Setup(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	want := []string{"redirect-test", "redirect-test", "bootstrap:26.12.02"}
	if fmt.Sprint(c.pulls) != fmt.Sprint(want) {
		t.Fatalf("want pulls %v, got %v", want, c.pulls)
	}
	for _, step := range []*Step{latest, pinned, present} {
		if step.Pull != PullIfNotExists {
			t.Fatalf("%s: want pull policy %v, got %v", step.Name, PullIfNotExists, step.Pull)
		}
	}
	if build.Pull != PullDefault {
		t.Fatalf("build: want pull policy %v, got %v", PullDefault, build.Pull)
	}
	if len(c.networks) != 1 {
		t.Fatalf("want the network created, got %v", c.networks)
	}
}

func TestSetup_FailsWhenAServiceImageCannotBePulled(t *testing.T) {
	var errs []error
	for i := 0; i < pullAttempts; i++ {
		errs = append(errs, fmt.Errorf("net/http: TLS handshake timeout"))
	}
	c := &fakeDockerClient{pullErrs: errs}
	spec := &Spec{Steps: []*Step{{Name: "api.redirect", Image: "redirect-test", Detach: true}}, Network: Network{ID: "net"}}
	err := newTestEngine(c).Setup(context.Background(), spec)
	want := "cannot pull image redirect-test for api.redirect: net/http: TLS handshake timeout"
	if err == nil || err.Error() != want {
		t.Fatalf("want %q, got %v", want, err)
	}
	if len(c.networks) != 0 {
		t.Fatalf("want no network created, got %v", c.networks)
	}
}

func TestSetup_LeavesPullNeverServicesAlone(t *testing.T) {
	c := &fakeDockerClient{missing: map[string]bool{"local:1": true}}
	step := &Step{Name: "local", Image: "local:1", Detach: true, Pull: PullNever}
	spec := &Spec{Steps: []*Step{step}, Network: Network{ID: "net"}}
	if err := newTestEngine(c).Setup(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	if len(c.pulls) != 0 {
		t.Fatalf("want no pulls, got %v", c.pulls)
	}
	if step.Pull != PullNever {
		t.Fatalf("want pull policy %v, got %v", PullNever, step.Pull)
	}
}
