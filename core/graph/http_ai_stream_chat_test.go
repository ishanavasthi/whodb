//go:build !arm && !riscv64

/*
 * Copyright 2026 Clidey, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package graph

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/clidey/whodb/core/baml_client/types"
	"github.com/clidey/whodb/core/graph/model"
	"github.com/clidey/whodb/core/src/source"
)

type chatReplyRecorder struct {
	queries []string
	result  *source.RowsResult
}

func (r *chatReplyRecorder) RunReadOnlyQuery(_ context.Context, query string, _ ...any) (*source.RowsResult, error) {
	r.queries = append(r.queries, query)
	if r.result != nil {
		return r.result, nil
	}
	return &source.RowsResult{}, nil
}

func processChatReply(t *testing.T, responses []types.ChatResponse, runner source.ReadOnlyQueryRunner) []*model.AIChatMessage {
	t.Helper()
	messages := make([]*model.AIChatMessage, 0, len(responses))
	for i := range responses {
		messages = append(messages, processFinalResponse(t.Context(), &responses[i], runner))
	}
	return chatMessagesForClient(messages)
}

type streamedChatMessage struct {
	Type                 string
	Text                 string
	RequiresConfirmation bool
	Result               *struct {
		Rows [][]string
	}
}

func sseChatMessages(t *testing.T, messages []*model.AIChatMessage) []streamedChatMessage {
	t.Helper()
	response := httptest.NewRecorder()
	for _, message := range messages {
		SendSSEMessage(response, response, message)
	}
	SendSSEDone(response, response)

	var parsed []streamedChatMessage
	for _, block := range strings.Split(response.Body.String(), "\n\n") {
		if !strings.HasPrefix(block, "event: message\n") {
			continue
		}
		line := strings.TrimPrefix(strings.SplitN(block, "\n", 2)[1], "data: ")
		var message streamedChatMessage
		if err := json.Unmarshal([]byte(line), &message); err != nil {
			t.Fatalf("chat stream message was not JSON: %v", err)
		}
		parsed = append(parsed, message)
	}
	return parsed
}

func TestChatReplyKeepsMessageAlongsideSelect(t *testing.T) {
	question := "Since updates change data, I want to confirm before making the change. If you reply 'yes, go ahead', I'll run: UPDATE orders SET status = 'shipped' WHERE id = 1001;"
	selectSQL := "SELECT id, user_id, status, total_cents, ordered_at FROM orders WHERE id = 1001;"
	get := types.OperationTypeGET
	runner := &chatReplyRecorder{result: &source.RowsResult{
		Columns: []source.Column{{Name: "id", Type: "integer"}, {Name: "status", Type: "text"}},
		Rows:    [][]string{{"1001", "paid"}},
	}}

	messages := processChatReply(t, []types.ChatResponse{
		{Type: types.ChatMessageTypeMESSAGE, Text: question},
		{Type: types.ChatMessageTypeSQL, Operation: &get, Text: selectSQL},
	}, runner)
	streamed := sseChatMessages(t, messages)

	if len(streamed) != 2 {
		t.Fatalf("message plus SELECT reply dropped items: %#v", streamed)
	}
	if streamed[0].Type != "message" || streamed[0].Text != question {
		t.Fatalf("confirmation question was not kept with the SELECT result: %#v", streamed[0])
	}
	if streamed[1].Type != "sql:get" || streamed[1].Text != selectSQL || streamed[1].Result == nil {
		t.Fatalf("SELECT result was not streamed with the confirmation question: %#v", streamed[1])
	}
	if len(runner.queries) != 1 || runner.queries[0] != selectSQL {
		t.Fatalf("SELECT was not executed once: %#v", runner.queries)
	}
}

func TestChatReplyHoldsUpdateDraftForConfirmation(t *testing.T) {
	explanation := "I'll update order 1001 to shipped. Please confirm the change."
	updateSQL := "UPDATE orders SET status = 'shipped' WHERE id = 1001;"
	update := types.OperationTypeUPDATE
	runner := &chatReplyRecorder{}

	messages := processChatReply(t, []types.ChatResponse{
		{Type: types.ChatMessageTypeMESSAGE, Text: explanation},
		{Type: types.ChatMessageTypeSQL, Operation: &update, Text: updateSQL},
	}, runner)
	streamed := sseChatMessages(t, messages)

	if len(streamed) != 2 {
		t.Fatalf("message plus UPDATE reply dropped items: %#v", streamed)
	}
	if streamed[0].Type != "message" || streamed[0].Text != explanation {
		t.Fatalf("UPDATE explanation was not kept with the draft: %#v", streamed[0])
	}
	if streamed[1].Type != "sql:update" || streamed[1].Text != updateSQL || !streamed[1].RequiresConfirmation {
		t.Fatalf("UPDATE was not held for confirmation: %#v", streamed[1])
	}
	if len(runner.queries) != 0 {
		t.Fatalf("UPDATE reached the read-only executor: %#v", runner.queries)
	}
}

func TestChatReplyKeepsQuestionSelectAndUpdateDraft(t *testing.T) {
	question := "Here is order 1001 as it stands now. Please confirm the update."
	selectSQL := "SELECT id, status FROM orders WHERE id = 1001;"
	updateSQL := "UPDATE orders SET status = 'shipped' WHERE id = 1001;"
	get := types.OperationTypeGET
	update := types.OperationTypeUPDATE
	runner := &chatReplyRecorder{result: &source.RowsResult{
		Columns: []source.Column{{Name: "id", Type: "integer"}, {Name: "status", Type: "text"}},
		Rows:    [][]string{{"1001", "paid"}},
	}}

	messages := processChatReply(t, []types.ChatResponse{
		{Type: types.ChatMessageTypeMESSAGE, Text: question},
		{Type: types.ChatMessageTypeSQL, Operation: &get, Text: selectSQL},
		{Type: types.ChatMessageTypeSQL, Operation: &update, Text: updateSQL},
	}, runner)
	streamed := sseChatMessages(t, messages)

	if len(streamed) != 3 {
		t.Fatalf("confirmation reply dropped items: %#v", streamed)
	}
	if streamed[0].Type != "message" || streamed[0].Text != question {
		t.Fatalf("confirmation question was dropped: %#v", streamed[0])
	}
	if streamed[1].Type != "sql:get" || streamed[1].Result == nil {
		t.Fatalf("preview SELECT was not streamed: %#v", streamed[1])
	}
	if streamed[2].Type != "sql:update" || !streamed[2].RequiresConfirmation {
		t.Fatalf("UPDATE draft was not held for confirmation: %#v", streamed[2])
	}
	if len(runner.queries) != 1 || runner.queries[0] != selectSQL {
		t.Fatalf("only the preview SELECT should run: %#v", runner.queries)
	}
}
