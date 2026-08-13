package httpapi

import (
	"net/http"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
)

// channelRef resolves the {ref} path value, reporting failure to the client.
func (s *Server) channelRef(w http.ResponseWriter, r *http.Request) (model.Channel, bool) {
	ch, err := s.svc.Channel(r.Context(), r.PathValue("ref"))
	if err != nil {
		fail(w, s.log, r, err)
		return model.Channel{}, false
	}
	return ch, true
}

// roleRef parses the {role} path value.
func (s *Server) roleRef(w http.ResponseWriter, r *http.Request) (model.Name, bool) {
	role, err := model.ParseName("role", r.PathValue("role"))
	if err != nil {
		fail(w, s.log, r, err)
		return "", false
	}
	return role, true
}

// handleSay posts an owner message.
//
// The author is not in the body and cannot be: the design derives authorship from the
// operation, and this route is owner-authenticated, so it creates a human
// message. There is no field a caller could set to claim otherwise.
func (s *Server) handleSay(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	var body SayBody
	if !decodeJSON(w, r, &body) {
		return
	}
	mentions := make([]model.Name, 0, len(body.Mentions))
	for _, raw := range body.Mentions {
		name, err := model.ParseName("mention", raw)
		if err != nil {
			fail(w, s.log, r, err)
			return
		}
		mentions = append(mentions, name)
	}

	out, replayed, err := s.svc.Say(r.Context(), service.SayRequest{
		ChannelID: ch.ID,
		Body:      body.Body,
		Mentions:  mentions,
		Priority:  model.Priority(body.Priority),
		Task:      body.Task,
		Key:       idempotencyKeyFrom(r.Context()),
	})
	// The header is set before the error is examined, because a refusal is one
	// of the outcomes this route replays: the pre-persistence gate records its
	// findings under the same key, so a retry of a rejected
	// message is answered from the record and must say so. Marking only
	// successes would report the replay of a 200 and hide the replay of a 422.
	if replayed {
		markReplayed(w)
	}
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sayView(out), nil)
}

func (s *Server) handleDispatchMode(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	var body DispatchModeBody
	if !decodeJSON(w, r, &body) {
		return
	}
	out, replayed, err := s.svc.SetDispatchMode(r.Context(), ch.ID,
		model.DispatchMode(body.Mode), idempotencyKeyFrom(r.Context()))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		markReplayed(w)
	}
	view := DispatchModeView{Channel: channelView(out.Channel)}
	for _, id := range out.HeldJobs {
		view.HeldJobs = append(view.HeldJobs, id.String())
	}
	if view.HeldJobs == nil {
		view.HeldJobs = []string{}
	}
	writeJSON(w, http.StatusOK, view, nil)
}

func (s *Server) handleLifecycle(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	var body LifecycleBody
	if !decodeJSON(w, r, &body) {
		return
	}
	out, replayed, err := s.svc.SetChannelLifecycle(r.Context(), ch.ID,
		model.ChannelLifecycle(body.Lifecycle), idempotencyKeyFrom(r.Context()))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		markReplayed(w)
	}
	writeJSON(w, http.StatusOK, channelView(out), nil)
}

func (s *Server) handleFindings(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	limit, err := intQuery(r.URL.Query().Get("limit"), 50)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	findings, err := s.svc.Findings(r.Context(), ch.ID, limit)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out := make([]FindingView, 0, len(findings))
	for _, f := range findings {
		out = append(out, findingView(f))
	}
	writeJSON(w, http.StatusOK, out, nil)
}

func (s *Server) handleListAgents(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	bindings, err := s.svc.ListAgents(r.Context(), ch.ID)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out := make([]BindingView, 0, len(bindings))
	for _, b := range bindings {
		out = append(out, bindingView(b))
	}
	writeJSON(w, http.StatusOK, out, nil)
}

func (s *Server) handleAddAgent(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	var body AddAgentBody
	if !decodeJSON(w, r, &body) {
		return
	}
	role, err := model.ParseName("role", body.Role)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out, replayed, err := s.svc.AddAgent(r.Context(), service.AddAgentRequest{
		ChannelID:        ch.ID,
		Role:             role,
		Provider:         model.Provider(body.Provider),
		Executable:       body.Executable,
		Profile:          model.PermissionProfile(body.Profile),
		Model:            model.ConfigValue(body.Model),
		Effort:           model.ConfigValue(body.Effort),
		InstructionsFile: body.InstructionsFile,
		Key:              idempotencyKeyFrom(r.Context()),
	})
	// Ordered as in handleSay: a refused instruction snapshot is a replayable
	// outcome of this route.
	if replayed {
		markReplayed(w)
	}
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, bindingView(out), nil)
}

func (s *Server) handleAgentStatus(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	role, ok := s.roleRef(w, r)
	if !ok {
		return
	}
	out, err := s.svc.AgentStatus(r.Context(), ch.ID, role)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, agentStatusView(out), nil)
}

func (s *Server) handleSetAgentConfig(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	role, ok := s.roleRef(w, r)
	if !ok {
		return
	}
	var body SetAgentConfigBody
	if !decodeJSON(w, r, &body) {
		return
	}
	out, replayed, err := s.svc.SetAgentConfig(r.Context(), service.SetAgentConfigRequest{
		ChannelID: ch.ID,
		Role:      role,
		// A pointer distinguishes "not mentioned" from "cleared", which an
		// empty string cannot: both would arrive as "".
		Model:     model.ConfigValue(derefString(body.Model)),
		SetModel:  body.Model != nil,
		NoModel:   body.NoModel,
		Effort:    model.ConfigValue(derefString(body.Effort)),
		SetEffort: body.Effort != nil,
		NoEffort:  body.NoEffort,
		Key:       idempotencyKeyFrom(r.Context()),
	})
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		markReplayed(w)
	}
	writeJSON(w, http.StatusOK, configRevisionResultView(out), nil)
}

func (s *Server) handleSetInstructions(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	role, ok := s.roleRef(w, r)
	if !ok {
		return
	}
	var body SetInstructionsBody
	if !decodeJSON(w, r, &body) {
		return
	}
	out, replayed, err := s.svc.SetInstructions(r.Context(), service.SetInstructionsRequest{
		ChannelID:    ch.ID,
		Role:         role,
		File:         body.File,
		ResetSession: body.ResetSession,
		Key:          idempotencyKeyFrom(r.Context()),
	})
	// Ordered as in handleSay: a refused instruction snapshot is a replayable
	// outcome of this route.
	if replayed {
		markReplayed(w)
	}
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, configRevisionResultView(out), nil)
}

func (s *Server) handleSetAgentEnabled(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	role, ok := s.roleRef(w, r)
	if !ok {
		return
	}
	var body SetEnabledBody
	if !decodeJSON(w, r, &body) {
		return
	}
	out, replayed, err := s.svc.SetAgentEnabled(r.Context(), ch.ID, role, body.Enabled,
		idempotencyKeyFrom(r.Context()))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		markReplayed(w)
	}
	writeJSON(w, http.StatusOK, bindingView(out), nil)
}

func (s *Server) handleListHandoffs(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	rules, err := s.svc.ListHandoffRules(r.Context(), ch.ID)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out := make([]HandoffRuleView, 0, len(rules))
	for _, h := range rules {
		out = append(out, handoffRuleView(h))
	}
	writeJSON(w, http.StatusOK, out, nil)
}

func (s *Server) handleSetHandoff(w http.ResponseWriter, r *http.Request) {
	ch, ok := s.channelRef(w, r)
	if !ok {
		return
	}
	var body SetHandoffBody
	if !decodeJSON(w, r, &body) {
		return
	}
	from, err := model.ParseName("from role", body.From)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	to, err := model.ParseName("to role", body.To)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out, replayed, err := s.svc.SetHandoff(r.Context(), ch.ID, from, to, body.Allow,
		idempotencyKeyFrom(r.Context()))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		markReplayed(w)
	}
	writeJSON(w, http.StatusOK, HandoffChangeView{
		Rule:    handoffRuleView(out.Rule),
		Allowed: body.Allow,
		Changed: out.Changed,
	}, nil)
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
