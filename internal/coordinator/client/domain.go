package client

import (
	"context"
	"net/url"
	"strconv"

	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// channelPath builds a path under one channel, escaping the reference.
//
// The reference reaches the coordinator as a path segment, and a channel name
// is user input: escaping it here means no caller can assemble a URL by
// concatenation and have a crafted name select a different route.
func channelPath(ref string, suffix ...string) string {
	path := "/v1/channels/" + url.PathEscape(ref)
	for _, s := range suffix {
		path += "/" + s
	}
	return path
}

// Say posts an owner message and returns what it created.
func (c *Client) Say(
	ctx context.Context, ref string, body httpapi.SayBody, key model.IdempotencyKey,
) (httpapi.SayView, bool, error) {
	var out httpapi.SayView
	resp, err := c.post(ctx, channelPath(ref, "messages"), key, body, &out)
	if err != nil {
		return httpapi.SayView{}, false, err
	}
	return out, resp.Header.Get("Idempotency-Replayed") == "true", nil
}

// SetDispatchMode is `veil auto on|off`.
func (c *Client) SetDispatchMode(
	ctx context.Context, ref, mode string, key model.IdempotencyKey,
) (httpapi.DispatchModeView, error) {
	var out httpapi.DispatchModeView
	_, err := c.post(ctx, channelPath(ref, "dispatch-mode"), key, httpapi.DispatchModeBody{Mode: mode}, &out)
	return out, err
}

// SetLifecycle is `veil channel pause|resume`.
func (c *Client) SetLifecycle(
	ctx context.Context, ref, lifecycle string, key model.IdempotencyKey,
) (httpapi.ChannelView, error) {
	var out httpapi.ChannelView
	_, err := c.post(ctx, channelPath(ref, "lifecycle"), key,
		httpapi.LifecycleBody{Lifecycle: lifecycle}, &out)
	return out, err
}

// Findings returns a channel's redacted policy findings, newest first.
func (c *Client) Findings(ctx context.Context, ref string, limit int) ([]httpapi.FindingView, error) {
	q := url.Values{}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out []httpapi.FindingView
	_, err := c.get(ctx, channelPath(ref, "findings"), q, &out)
	return out, err
}

// ListAgents returns a channel's role bindings, enabled first.
func (c *Client) ListAgents(ctx context.Context, ref string) ([]httpapi.BindingView, error) {
	var out []httpapi.BindingView
	_, err := c.get(ctx, channelPath(ref, "agents"), nil, &out)
	return out, err
}

// AddAgent registers a role binding.
func (c *Client) AddAgent(
	ctx context.Context, ref string, body httpapi.AddAgentBody, key model.IdempotencyKey,
) (httpapi.BindingView, error) {
	var out httpapi.BindingView
	_, err := c.post(ctx, channelPath(ref, "agents"), key, body, &out)
	return out, err
}

// AgentStatus returns one binding with the configuration it will run under.
func (c *Client) AgentStatus(ctx context.Context, ref, role string) (httpapi.AgentStatusView, error) {
	var out httpapi.AgentStatusView
	_, err := c.get(ctx, channelPath(ref, "agents", url.PathEscape(role)), nil, &out)
	return out, err
}

// SetAgentConfig changes a binding's model and effort.
func (c *Client) SetAgentConfig(
	ctx context.Context, ref, role string, body httpapi.SetAgentConfigBody, key model.IdempotencyKey,
) (httpapi.ConfigRevisionResultView, error) {
	var out httpapi.ConfigRevisionResultView
	_, err := c.post(ctx, channelPath(ref, "agents", url.PathEscape(role), "config"), key, body, &out)
	return out, err
}

// SetInstructions replaces a binding's role-instruction snapshot.
func (c *Client) SetInstructions(
	ctx context.Context, ref, role string, body httpapi.SetInstructionsBody, key model.IdempotencyKey,
) (httpapi.ConfigRevisionResultView, error) {
	var out httpapi.ConfigRevisionResultView
	_, err := c.post(ctx, channelPath(ref, "agents", url.PathEscape(role), "instructions"), key, body, &out)
	return out, err
}

// SetAgentEnabled enables or disables a binding.
func (c *Client) SetAgentEnabled(
	ctx context.Context, ref, role string, enabled bool, key model.IdempotencyKey,
) (httpapi.BindingView, error) {
	var out httpapi.BindingView
	_, err := c.post(ctx, channelPath(ref, "agents", url.PathEscape(role), "enabled"), key,
		httpapi.SetEnabledBody{Enabled: enabled}, &out)
	return out, err
}

// ListHandoffs returns a channel's allowed agent-to-agent edges.
func (c *Client) ListHandoffs(ctx context.Context, ref string) ([]httpapi.HandoffRuleView, error) {
	var out []httpapi.HandoffRuleView
	_, err := c.get(ctx, channelPath(ref, "handoffs"), nil, &out)
	return out, err
}

// SetHandoff allows or denies one edge.
func (c *Client) SetHandoff(
	ctx context.Context, ref, from, to string, allow bool, key model.IdempotencyKey,
) (httpapi.HandoffChangeView, error) {
	var out httpapi.HandoffChangeView
	_, err := c.post(ctx, channelPath(ref, "handoffs"), key,
		httpapi.SetHandoffBody{From: from, To: to, Allow: allow}, &out)
	return out, err
}
