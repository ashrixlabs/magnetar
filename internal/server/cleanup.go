package server

import (
	"errors"
	"fmt"
)

type cleanupStack struct {
	actions []cleanupAction
}

type cleanupAction struct {
	name string
	run  func() error
}

func (s *cleanupStack) push(name string, action func() error) {
	s.actions = append(s.actions, cleanupAction{name: name, run: action})
}

func (s *cleanupStack) run() error {
	var cleanupErr error
	for i := len(s.actions) - 1; i >= 0; i-- {
		if err := s.actions[i].run(); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("%s: %w", s.actions[i].name, err))
		}
	}
	s.actions = nil
	return cleanupErr
}

func (s *cleanupStack) release() {
	s.actions = nil
}
