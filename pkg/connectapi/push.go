// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/push"
	"go.graveland.dev/rafiki/pkg/server"
)

// PushCaller is the user of a push call and the login they called with. A phone
// belongs to both.
type PushCaller struct {
	Owner   string
	TokenID string
}

// PushManager is the daemon's side of the push verbs. Its errors are
// *connect.Error; anything else is reported as internal with the text redacted.
type PushManager interface {
	Setup(ctx context.Context) (push.Setup, error)
	Put(ctx context.Context, caller PushCaller, d push.Device) (push.Device, error)
	List(ctx context.Context, owner string) ([]push.Device, error)
	Delete(ctx context.Context, owner, id string) error
	Test(ctx context.Context, owner, id string) error
	ReportActivity(ctx context.Context, owner string, active bool) error
}

// SetPushManager attaches the push backend. A nil manager is refused rather than
// stored, the same rule as SetSecretManager.
func (s *Server) SetPushManager(m PushManager) {
	if m == nil {
		return
	}
	s.push.Store(&m)
}

// pushCall resolves the backend and the caller of one push verb.
func (s *Server) pushCall(ctx context.Context) (PushManager, PushCaller, error) {
	p := s.push.Load()
	if p == nil {
		return nil, PushCaller{}, connect.NewError(connect.CodeUnavailable, errors.New("push backend not yet wired"))
	}
	id := server.IdentityFromContext(ctx)
	if id == nil || !id.IsUserCredential() || id.UserID == "" || id.TokenID == "" {
		return nil, PushCaller{}, connect.NewError(connect.CodePermissionDenied,
			errors.New("push notifications need a user credential"))
	}
	return *p, PushCaller{Owner: id.UserID, TokenID: id.TokenID}, nil
}

func pushError(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	return unmappedErr(err, "mapper", "pushError")
}

func (s *Server) GetPushSetup(
	ctx context.Context, _ *connect.Request[rafikiv1.GetPushSetupRequest],
) (*connect.Response[rafikiv1.GetPushSetupResponse], error) {
	m, _, err := s.pushCall(ctx)
	if err != nil {
		return nil, err
	}
	setup, err := m.Setup(ctx)
	if err != nil {
		return nil, pushError(err)
	}
	return connect.NewResponse(&rafikiv1.GetPushSetupResponse{
		Off: setup.Off, ServerKey: setup.ServerKey, Relays: setup.Relays, Kinds: kindStrings(setup.Kinds),
	}), nil
}

func (s *Server) PutPushDevice(
	ctx context.Context, req *connect.Request[rafikiv1.PutPushDeviceRequest],
) (*connect.Response[rafikiv1.PutPushDeviceResponse], error) {
	m, caller, err := s.pushCall(ctx)
	if err != nil {
		return nil, err
	}
	kinds := make([]push.Kind, 0, len(req.Msg.GetKinds()))
	for _, k := range req.Msg.GetKinds() {
		kinds = append(kinds, push.Kind(k))
	}
	d, err := m.Put(ctx, caller, push.Device{
		Owner: caller.Owner, InstallID: req.Msg.GetInstallId(), Name: req.Msg.GetName(), Relay: req.Msg.GetRelay(),
		Permit: req.Msg.GetPermit(), MessageKey: req.Msg.GetMessageKey(), Kinds: kinds, Badge: req.Msg.GetBadge(),
	})
	if err != nil {
		return nil, pushError(err)
	}
	return connect.NewResponse(&rafikiv1.PutPushDeviceResponse{Device: toProtoPushDevice(d)}), nil
}

func (s *Server) ListPushDevices(
	ctx context.Context, _ *connect.Request[rafikiv1.ListPushDevicesRequest],
) (*connect.Response[rafikiv1.ListPushDevicesResponse], error) {
	m, caller, err := s.pushCall(ctx)
	if err != nil {
		return nil, err
	}
	devices, err := m.List(ctx, caller.Owner)
	if err != nil {
		return nil, pushError(err)
	}
	out := make([]*rafikiv1.PushDevice, 0, len(devices))
	for _, d := range devices {
		out = append(out, toProtoPushDevice(d))
	}
	return connect.NewResponse(&rafikiv1.ListPushDevicesResponse{Devices: out}), nil
}

func (s *Server) DeletePushDevice(
	ctx context.Context, req *connect.Request[rafikiv1.DeletePushDeviceRequest],
) (*connect.Response[rafikiv1.DeletePushDeviceResponse], error) {
	m, caller, err := s.pushCall(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.Delete(ctx, caller.Owner, req.Msg.GetId()); err != nil {
		return nil, pushError(err)
	}
	return connect.NewResponse(&rafikiv1.DeletePushDeviceResponse{}), nil
}

func (s *Server) TestPush(
	ctx context.Context, req *connect.Request[rafikiv1.TestPushRequest],
) (*connect.Response[rafikiv1.TestPushResponse], error) {
	m, caller, err := s.pushCall(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.Test(ctx, caller.Owner, req.Msg.GetId()); err != nil {
		return nil, pushError(err)
	}
	return connect.NewResponse(&rafikiv1.TestPushResponse{}), nil
}

func (s *Server) ReportActivity(
	ctx context.Context, req *connect.Request[rafikiv1.ReportActivityRequest],
) (*connect.Response[rafikiv1.ReportActivityResponse], error) {
	m, caller, err := s.pushCall(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.ReportActivity(ctx, caller.Owner, req.Msg.GetActive()); err != nil {
		return nil, pushError(err)
	}
	return connect.NewResponse(&rafikiv1.ReportActivityResponse{}), nil
}

var pushDeviceStates = map[push.DeviceState]rafikiv1.PushDeviceState{
	push.DeviceActive:    rafikiv1.PushDeviceState_PUSH_DEVICE_STATE_ACTIVE,
	push.DeviceGone:      rafikiv1.PushDeviceState_PUSH_DEVICE_STATE_GONE,
	push.DeviceSignedOut: rafikiv1.PushDeviceState_PUSH_DEVICE_STATE_SIGNED_OUT,
}

func toProtoPushDevice(d push.Device) *rafikiv1.PushDevice {
	return &rafikiv1.PushDevice{
		Id: d.ID, InstallId: d.InstallID, Name: d.Name, Relay: d.Relay, Permit: d.Permit,
		Kinds: kindStrings(d.Kinds), Badge: d.Badge, State: pushDeviceStates[d.State],
		CreatedAt: timestamppb.New(d.CreatedAt), UpdatedAt: timestamppb.New(d.UpdatedAt),
		LastSuccessAt: optionalTime(d.LastSuccessAt), LastError: d.LastError, LastErrorAt: optionalTime(d.LastErrorAt),
	}
}

func optionalTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func kindStrings(kinds []push.Kind) []string {
	out := make([]string, 0, len(kinds))
	for _, k := range kinds {
		out = append(out, string(k))
	}
	return out
}
