package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/daedalus-garage/wings/internal/config"
)

// TinyParseSalvageInput carries the complete transcription prompt —
// template.TinyParse over the captured stranded prose, built workflow-side:
// the workflow owns the payload contract and validates the reply with its
// own parse machinery, so this activity is the dial alone. Timeout is the
// parsed seat's call budget (config tiny.parse_salvage_timeout, resolved
// onto the workflow input at start like the round timeouts): it is both
// this HTTP request's deadline and the scheduling activity's
// StartToCloseTimeout, so the outer window is the configured budget rather
// than a truncation of it. Zero — a pre-field replay — takes
// config.DefaultTinyParseSalvageTimeout.
type TinyParseSalvageInput struct {
	Prompt  string
	Timeout time.Duration
}

// TinyParseSalvageOutput is the parsing seat's reply. OK reports that the
// seat answered with non-empty text; Text is that raw reply, unvalidated —
// the workflow's parse machinery decides whether it is a usable subtask
// queue.
type TinyParseSalvageOutput struct {
	OK   bool
	Text string
}

// salvageBudget resolves the salvage call's budget: the configured value,
// or the default when the input predates it (zero). An explicit unlimited
// config resolves to the UnlimitedTimeout sentinel, which a context
// deadline tolerates as the effectively-never bound it is.
func salvageBudget(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return config.DefaultTinyParseSalvageTimeout
	}
	return timeout
}

// TinyParseSalvageActivity dials the tiny parse seat — the parser model
// (tiny.parser.model, exported as WINGS_TINY_PARSER_MODEL) at the
// parser endpoint (tiny.parser.url, exported as WINGS_TINY_PARSER_URL,
// falling back to the provider's serving url OPENAI_API_BASE /
// OPENAI_BASE_URL) with the parser key (tiny.parser.key, exported as
// WINGS_TINY_PARSER_KEY, falling back to OPENAI_API_KEY) — with one
// non-streaming chat completion and returns its reply. The layer is
// fail-open by contract: an unconfigured seat, an unreachable endpoint, a
// non-200, a decode failure, or an empty answer all return OK=false with a
// nil error, so the caller parks exactly as the unarmed path would have —
// the parse AI may only recover a doomed round, never wedge the run — and
// the workflow's single-attempt retry policy plus this shape keep the call
// at exactly one per run (the verdict-repair layer's posture).
func TinyParseSalvageActivity(ctx context.Context, in TinyParseSalvageInput) (TinyParseSalvageOutput, error) {
	model := os.Getenv(config.TinyParserModelEnv)
	base := os.Getenv(config.TinyParserURLEnv)
	if base == "" {
		base = os.Getenv("OPENAI_API_BASE")
		if base == "" {
			base = os.Getenv("OPENAI_BASE_URL")
		}
	}
	key := os.Getenv(config.TinyParserKeyEnv)
	if key == "" {
		key = os.Getenv("OPENAI_API_KEY")
	}
	if in.Prompt == "" || model == "" || base == "" {
		return TinyParseSalvageOutput{}, nil
	}
	body := map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "user", "content": in.Prompt},
		},
		"stream": false,
	}
	// The salvage face honors the wire thinking knob: tiny.parser's own
	// disable_thinking (WINGS_TINY_PARSER_THINKING) read first, falling
	// through to the provider's disable_thinking (WINGS_OPENAI_THINKING)
	// as today. Only the strict "off" value stages the encoding — unset or
	// garbage sends nothing and the backend's own thinking default stands,
	// the same don't-send semantics the jailed-round stagings use. The
	// thinking budget (WINGS_TINY_PARSER_THINKING_BUDGET) stages a raw int
	// token value alongside it when set.
	thinkingOff := false
	if os.Getenv(config.TinyParserThinkingEnv) == "off" {
		thinkingOff = true
	} else if os.Getenv(config.OpenAIThinkingEnv) == "off" {
		thinkingOff = true
	}
	if thinkingOff {
		body["chat_template_kwargs"] = map[string]any{"enable_thinking": false}
	}
	if v := os.Getenv(config.TinyParserThinkingBudgetEnv); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			if body["chat_template_kwargs"] == nil {
				body["chat_template_kwargs"] = map[string]any{}
			}
			body["chat_template_kwargs"].(map[string]any)["thinking_budget"] = n
		}
	}
	reqBody, err := json.Marshal(body)
	if err != nil { // unreachable: map of marshalable values
		return TinyParseSalvageOutput{}, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, salvageBudget(in.Timeout))
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost,
		strings.TrimSuffix(base, "/")+"/chat/completions", bytes.NewReader(reqBody))
	if err != nil {
		return TinyParseSalvageOutput{}, nil
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		activityLogger(ctx).Warn("Tiny parse salvage: parsing-AI call failed", "Error", err)
		return TinyParseSalvageOutput{}, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		activityLogger(ctx).Warn("Tiny parse salvage: parsing-AI endpoint answered non-200", "Status", resp.StatusCode)
		return TinyParseSalvageOutput{}, nil
	}
	var completion struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&completion); err != nil {
		activityLogger(ctx).Warn("Tiny parse salvage: parsing-AI reply is not a chat completion", "Error", err)
		return TinyParseSalvageOutput{}, nil
	}
	if len(completion.Choices) == 0 || completion.Choices[0].Message.Content == "" {
		activityLogger(ctx).Warn("Tiny parse salvage: parsing-AI reply carried no content")
		return TinyParseSalvageOutput{}, nil
	}
	return TinyParseSalvageOutput{OK: true, Text: completion.Choices[0].Message.Content}, nil
}
