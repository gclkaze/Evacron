package models

import (
	"encoding/json"
)

type WSMessage struct {
	Type  string          `json:"type"`
	ID    string          `json:"id,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
	Error string          `json:"error,omitempty"`
}

func (m WSMessage) ToBytes() ([]byte, error) {
	return json.Marshal(m)
}
