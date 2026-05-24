package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"

	"github.com/jackc/pgx/v5/pgproto3"
)

type Proxy struct {
	frontend *pgproto3.Frontend
	backend  *pgproto3.Backend

	frontendConn net.Conn
	backendConn  net.Conn

	frontendFD int
}

func NewProxy(frontendConn, backendConn net.Conn) *Proxy {
	backend := pgproto3.NewBackend(frontendConn, frontendConn)
	frontend := pgproto3.NewFrontend(backendConn, backendConn)

	// Get file descriptors for logging
	frontendFD := -1

	if tc, ok := frontendConn.(*net.TCPConn); ok {
		if f, err := tc.File(); err == nil {
			frontendFD = int(f.Fd())
			f.Close()
		}
	}

	proxy := &Proxy{
		frontend: frontend,
		backend:  backend,

		frontendConn: frontendConn,
		backendConn:  backendConn,

		frontendFD: frontendFD,
	}

	return proxy
}

func (p *Proxy) Run() error {
	defer p.Close()

	// Handle startup sequence first (synchronously)
	if err := p.handleStartupSequence(); err != nil {
		return fmt.Errorf("startup sequence failed: %w", err)
	}

	// Now start bidirectional proxy
	frontendErrChan := make(chan error, 1)
	frontendMsgChan := make(chan pgproto3.FrontendMessage)
	frontendNextChan := make(chan struct{})
	go p.readClientConn(frontendMsgChan, frontendNextChan, frontendErrChan)

	backendErrChan := make(chan error, 1)
	backendMsgChan := make(chan pgproto3.BackendMessage)
	backendNextChan := make(chan struct{})
	go p.readServerConn(backendMsgChan, backendNextChan, backendErrChan)

	for {
		select {
		case msg := <-frontendMsgChan:
			buf, err := json.Marshal(msg)
			if err != nil {
				return err
			}
			fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

			p.frontend.Send(msg)
			err = p.frontend.Flush()
			if err != nil {
				return err
			}
			frontendNextChan <- struct{}{}
		case msg := <-backendMsgChan:
			buf, err := json.Marshal(msg)
			if err != nil {
				return err
			}
			fmt.Printf("B[%d] %s\n", p.frontendFD, string(buf))

			p.backend.Send(msg)
			err = p.backend.Flush()
			if err != nil {
				return err
			}
			backendNextChan <- struct{}{}
		case err := <-frontendErrChan:
			return err
		case err := <-backendErrChan:
			return err
		}
	}
}

func (p *Proxy) handleStartupSequence() error {
	// Receive initial message (SSLRequest or StartupMessage)
	startupMessage, err := p.backend.ReceiveStartupMessage()
	if err != nil {
		return err
	}

	// Handle SSLRequest if present
	if _, ok := startupMessage.(*pgproto3.SSLRequest); ok {
		buf, _ := json.Marshal(startupMessage)
		fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

		// Forward SSLRequest
		p.frontend.Send(startupMessage)
		if err := p.frontend.Flush(); err != nil {
			return err
		}

		// Read 1-byte SSL response
		response := make([]byte, 1)
		if _, err := io.ReadFull(p.backendConn, response); err != nil {
			return err
		}

		fmt.Printf("B[%d] {\"Type\":\"SSLResponse\",\"Accept\":%v}\n", p.frontendFD, response[0] == 'S')

		// Forward response to client
		if _, err := p.frontendConn.Write(response); err != nil {
			return err
		}

		// Now get the actual startup message
		startupMessage, err = p.backend.ReceiveStartupMessage()
		if err != nil {
			return err
		}
	}

	// Forward StartupMessage
	buf, _ := json.Marshal(startupMessage)
	fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

	p.frontend.Send(startupMessage)
	if err := p.frontend.Flush(); err != nil {
		return err
	}

	// Now handle authentication and startup responses until ReadyForQuery
	for {
		// Receive backend message
		msg, err := p.frontend.Receive()
		if err != nil {
			return err
		}

		buf, _ := json.Marshal(msg)
		fmt.Printf("B[%d] %s\n", p.frontendFD, string(buf))

		// Forward to client
		p.backend.Send(msg)
		if err := p.backend.Flush(); err != nil {
			return err
		}

		// Check if this is an authentication request that needs a response
		switch msg.(type) {
		case *pgproto3.AuthenticationOk:
			// Authentication complete, wait for parameter status and ready
			continue
		case *pgproto3.AuthenticationCleartextPassword:
			// Set auth type for password message
			if err := p.backend.SetAuthType(pgproto3.AuthTypeCleartextPassword); err != nil {
				return err
			}

			// Get client response
			clientMsg, err := p.backend.Receive()
			if err != nil {
				return err
			}

			buf, _ := json.Marshal(clientMsg)
			fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

			// Forward to server
			p.frontend.Send(clientMsg)
			if err := p.frontend.Flush(); err != nil {
				return err
			}
		case *pgproto3.AuthenticationMD5Password:
			// Set auth type for MD5 password
			if err := p.backend.SetAuthType(pgproto3.AuthTypeMD5Password); err != nil {
				return err
			}

			// Get client response
			clientMsg, err := p.backend.Receive()
			if err != nil {
				return err
			}

			buf, _ := json.Marshal(clientMsg)
			fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

			// Forward to server
			p.frontend.Send(clientMsg)
			if err := p.frontend.Flush(); err != nil {
				return err
			}
		case *pgproto3.AuthenticationSASL:
			// Set auth type for SASL
			if err := p.backend.SetAuthType(pgproto3.AuthTypeSASL); err != nil {
				return err
			}

			// Get client response (SASLInitialResponse)
			clientMsg, err := p.backend.Receive()
			if err != nil {
				return err
			}

			buf, _ := json.Marshal(clientMsg)
			fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

			// Forward to server
			p.frontend.Send(clientMsg)
			if err := p.frontend.Flush(); err != nil {
				return err
			}
		case *pgproto3.AuthenticationSASLContinue:
			// Set auth type for SASL continue
			if err := p.backend.SetAuthType(pgproto3.AuthTypeSASLContinue); err != nil {
				return err
			}

			// Get client response (SASLResponse)
			clientMsg, err := p.backend.Receive()
			if err != nil {
				return err
			}

			buf, _ := json.Marshal(clientMsg)
			fmt.Printf("F[%d] %s\n", p.frontendFD, string(buf))

			// Forward to server
			p.frontend.Send(clientMsg)
			if err := p.frontend.Flush(); err != nil {
				return err
			}
		case *pgproto3.AuthenticationSASLFinal:
			// SASL complete, continue to wait for ready
			continue
		case *pgproto3.ReadyForQuery:
			// Startup sequence complete!
			return nil
		case *pgproto3.ErrorResponse:
			// Error during startup, but proxy it anyway
			return nil
		}
	}
}

func (p *Proxy) Close() error {
	frontendCloseErr := p.frontendConn.Close()
	backendCloseErr := p.backendConn.Close()

	if frontendCloseErr != nil {
		return frontendCloseErr
	}
	return backendCloseErr
}

func (p *Proxy) readClientConn(msgChan chan pgproto3.FrontendMessage, nextChan chan struct{}, errChan chan error) {
	for {
		msg, err := p.backend.Receive()
		if err != nil {
			errChan <- err
			return
		}

		msgChan <- msg
		<-nextChan
	}
}

func (p *Proxy) readServerConn(msgChan chan pgproto3.BackendMessage, nextChan chan struct{}, errChan chan error) {
	for {
		msg, err := p.frontend.Receive()
		if err != nil {
			errChan <- err
			return
		}

		msgChan <- msg
		<-nextChan
	}
}
