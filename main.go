package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/olekukonko/tablewriter"
)

type NodeID string

type Message struct {
	Type      string `json:"type"`
	From      NodeID `json:"from"`
	To        NodeID `json:"to"`
	Data      string `json:"data"`
	TTL       int    `json:"ttl"`
	MessageID string `json:"message_id"`
	Timestamp int64  `json:"timestamp"`
}

type Route struct {
	NextHop  NodeID `json:"next_hop"`
	Distance int    `json:"distance"`
	LastSeen int64  `json:"last_seen"`
}

type RoutingTable map[NodeID]Route

type HelloMessage struct {
	Type      string       `json:"type"`
	From      NodeID       `json:"from"`
	Routes    RoutingTable `json:"routes"`
	Timestamp int64        `json:"timestamp"`
}

type Node struct {
	id        NodeID
	port      int
	conn      *net.UDPConn
	routes    RoutingTable
	neighbors map[NodeID]*net.UDPAddr
	mu        sync.RWMutex
	ctx       context.Context
	cancel    context.CancelFunc
	// Statistics
	messagesSent     int
	messagesReceived int
	routeUpdates     int
	statsMu          sync.RWMutex
}

// Global variables for dynamic node management
var (
	allNodes   = make(map[NodeID]*Node)
	nodesMutex sync.RWMutex
	printMutex sync.Mutex // Ensures only one table prints at a time
)

func NewNode(id NodeID, port int) *Node {
	ctx, cancel := context.WithCancel(context.Background())
	node := &Node{
		id:        id,
		port:      port,
		routes:    make(RoutingTable),
		neighbors: make(map[NodeID]*net.UDPAddr),
		ctx:       ctx,
		cancel:    cancel,
	}

	// Register node globally
	nodesMutex.Lock()
	allNodes[id] = node
	nodesMutex.Unlock()

	return node
}

func (n *Node) Start() error {
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%d", n.port))
	if err != nil {
		return err
	}

	n.conn, err = net.ListenUDP("udp", addr)
	if err != nil {
		return err
	}

	log.Printf("Node %s started on port %d", n.id, n.port)

	// Start background routines
	go n.listenForMessages()
	go n.broadcastHello()
	go n.cleanupStaleRoutes()

	return nil
}

func (n *Node) Stop() {
	n.cancel()
	if n.conn != nil {
		n.conn.Close()
	}
}

func (n *Node) AddNeighbor(neighborID NodeID, port int) {
	addr, _ := net.ResolveUDPAddr("udp", fmt.Sprintf("127.0.0.1:%d", port))
	n.mu.Lock()
	n.neighbors[neighborID] = addr
	n.routes[neighborID] = Route{
		NextHop:  neighborID,
		Distance: 1,
		LastSeen: time.Now().Unix(),
	}
	n.mu.Unlock()
	log.Printf("Node %s: Added neighbor %s at port %d", n.id, neighborID, port)
}

func (n *Node) listenForMessages() {
	buffer := make([]byte, 1024)

	for {
		select {
		case <-n.ctx.Done():
			return
		default:
			n.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			length, addr, err := n.conn.ReadFromUDP(buffer)
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				log.Printf("Node %s: Read error: %v", n.id, err)
				continue
			}

			n.handleIncomingPacket(buffer[:length], addr)
		}
	}
}

func (n *Node) handleIncomingPacket(data []byte, from *net.UDPAddr) {
	// Try to parse as HelloMessage first
	var hello HelloMessage
	if err := json.Unmarshal(data, &hello); err == nil && hello.Type == "hello" {
		n.handleHelloMessage(hello, from)
		return
	}

	// Try to parse as regular Message
	var msg Message
	if err := json.Unmarshal(data, &msg); err == nil {
		n.handleMessage(msg)
		return
	}

	log.Printf("Node %s: Unknown packet format from %s", n.id, from)
}

// we use this to send a simple hello to each nodes, to find which node is active
func (n *Node) handleHelloMessage(hello HelloMessage, from *net.UDPAddr) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Update neighbor address
	n.neighbors[hello.From] = from

	// Update direct route to sender, always refreshing its LastSeen time
	n.routes[hello.From] = Route{
		NextHop:  hello.From,
		Distance: 1,
		LastSeen: time.Now().Unix(),
	}

	// Learn about routes advertised by this neighbor
	updated := false
	for dest, route := range hello.Routes {
		if dest == n.id {
			continue // Don't route to ourselves
		}

		newDistance := route.Distance + 1
		if newDistance > 7 { // Max 7 hops like BitChat
			continue
		}

		currentRoute, exists := n.routes[dest]

		// Update the route if:
		// 1. We don't have a route to this destination yet (!exists).
		// 2. We've found a shorter path (newDistance < currentRoute.Distance).
		// 3. The route is being re-advertised by our current next hop for that destination (currentRoute.NextHop == hello.From).
		//    this serves as "keep-alive" that refreshes the LastSeen timestamp.
		if !exists || newDistance < currentRoute.Distance || currentRoute.NextHop == hello.From {
			// If the new distance is different, or if the route didn't exist, log an update.
			if !exists || newDistance != currentRoute.Distance {
				updated = true
			}

			n.routes[dest] = Route{
				NextHop:  hello.From,
				Distance: newDistance,
				LastSeen: time.Now().Unix(),
			}
		}
	}
	if updated {
		log.Printf("Node %s: Updated routes via %s", n.id, hello.From)
		// Update route statistics
		n.statsMu.Lock()
		n.routeUpdates++
		n.statsMu.Unlock()
		// Ugh! deadlocks this should fix it
		// Call the unlocked version because we are already holding a write lock.
		n.printRoutingTableUnlocked()
	}
}

func (n *Node) handleMessage(msg Message) {
	if msg.TTL <= 0 {
		return // Drop expired messages
	}

	// Update statistics
	n.statsMu.Lock()
	n.messagesReceived++
	n.statsMu.Unlock()

	if msg.To == n.id {
		// Message is for the current node
		log.Printf("Node %s: Received message from %s: %s", n.id, msg.From, msg.Data)
		return
	}

	// else Forward the message
	n.forwardMessage(msg)
}

func (n *Node) forwardMessage(msg Message) {
	msg.TTL--
	if msg.TTL <= 0 {
		return
	}

	n.mu.RLock()
	route, exists := n.routes[msg.To]
	nextHopAddr, hasAddr := n.neighbors[route.NextHop]
	n.mu.RUnlock()

	if !exists || !hasAddr { // assumes the node is inactive so we drop the message
		log.Printf("Node %s: No route to %s, dropping message", n.id, msg.To)
		return
	}

	data, err := json.Marshal(msg)
	if err != nil {
			return
	}

	_, err = n.conn.WriteToUDP(data, nextHopAddr)
	if err != nil {
		log.Printf("Node %s: Forward error: %v", n.id, err)
		return
	}

	log.Printf("Node %s: Forwarded message from %s to %s via %s",
		n.id, msg.From, msg.To, route.NextHop)
}

func (n *Node) SendMessage(to NodeID, data string) {
	msg := Message{
		Type:      "data",
		From:      n.id,
		To:        to,
		Data:      data,
		TTL:       7,
		MessageID: fmt.Sprintf("%s-%d", n.id, time.Now().UnixNano()),
		Timestamp: time.Now().Unix(),
	}

	n.mu.RLock()
	route, exists := n.routes[to]
	nextHopAddr, hasAddr := n.neighbors[route.NextHop]
	n.mu.RUnlock()

	if !exists || !hasAddr {
		log.Printf("Node %s: No route to %s", n.id, to)
		return
	}

	msgData, err := json.Marshal(msg)
	if err != nil {
			return
	}

	_, err = n.conn.WriteToUDP(msgData, nextHopAddr)
	if err != nil {
		log.Printf("Node %s: Send error: %v", n.id, err)
		return
	}

	// Update statistics
	n.statsMu.Lock()
	n.messagesSent++
	n.statsMu.Unlock()

	log.Printf("Node %s: Sent message to %s via %s: %s",
		n.id, to, route.NextHop, data)
}

func (n *Node) broadcastHello() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			n.sendHello()
		}
	}
}

func (n *Node) sendHello() {
	n.mu.RLock()
	// Copy routes for broadcast (don't advertise routes through each neighbor back to them)
	routesToAdvertise := make(RoutingTable)
	maps.Copy(routesToAdvertise, n.routes)
	neighbors := make(map[NodeID]*net.UDPAddr)
	maps.Copy(neighbors, n.neighbors)
	n.mu.RUnlock()

	hello := HelloMessage{
		Type:      "hello",
		From:      n.id,
		Routes:    routesToAdvertise,
		Timestamp: time.Now().Unix(),
	}

	data, err := json.Marshal(hello)
	if err != nil {
		log.Printf("Node %s: Marshal hello error: %v", n.id, err)
		return
	}

	// Broadcast to all known neighbors
	for neighborID, addr := range neighbors {
		_, err := n.conn.WriteToUDP(data, addr)
		if err != nil {
			log.Printf("Node %s: Hello broadcast error to %s: %v", n.id, neighborID, err)
		}
	}
}

func (n *Node) cleanupStaleRoutes() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			n.mu.Lock()
			now := time.Now().Unix()
			for dest, route := range n.routes {
				if now-route.LastSeen > 15 { // Route expires after 15 seconds
					delete(n.routes, dest)
					log.Printf("Node %s: Route to %s expired", n.id, dest)
				}
			}
			n.mu.Unlock()
		}
	}
}

// printRoutingTableUnlocked performs the printing without acquiring any locks.
// It assumes the caller is already holding the necessary lock.
func (n *Node) printRoutingTableUnlocked() {
	// Ensure only one table prints at a time to prevent overlapping output
	printMutex.Lock()
	defer printMutex.Unlock()

	fmt.Printf("\n=== Node %s Routing Table ===\n", n.id)

	if len(n.routes) == 0 {
		fmt.Println("  (No routes discovered yet)")
		return
	}

	// Create a new table writer that writes to standard output
	table := tablewriter.NewTable(os.Stdout,
		tablewriter.WithHeader([]string{"Destination", "Next Hop", "Distance", "Age (s)"}),
	)

	// Sort destinations for consistent output
	var dests []string
	for dest := range n.routes {
		dests = append(dests, string(dest))
	}
	sort.Strings(dests)

	now := time.Now().Unix()
	for _, dest := range dests {
		route := n.routes[NodeID(dest)]
		age := now - route.LastSeen

		// Mark direct neighbors with asterisk
		nextHop := string(route.NextHop)
		if route.Distance == 1 {
			nextHop += " *"
		}

		// Add a row of data. All data must be strings.
		row := []string{
			string(dest),
			nextHop,
			strconv.Itoa(route.Distance),
			strconv.FormatInt(age, 10),
		}
		table.Append(row)
	}

	// Render the table to the console
	table.Render()
	fmt.Println()
}

func (n *Node) printRoutingTable() {
	n.mu.RLock()
	defer n.mu.RUnlock()
	n.printRoutingTableUnlocked()
}

// printNetworkStatistics displays statistics for all active nodes
func printNetworkStatistics(nodes []*Node) {
	printMutex.Lock()
	defer printMutex.Unlock()

	table := tablewriter.NewTable(os.Stdout,
		tablewriter.WithHeader([]string{"Node", "Messages Sent", "Messages Received", "Route Updates"}),
	)

	totalSent := 0
	totalReceived := 0
	totalUpdates := 0

	for _, node := range nodes {
		if node.ctx.Err() != nil {
			continue // Skip stopped nodes
		}

		node.statsMu.RLock()
		sent := node.messagesSent
		received := node.messagesReceived
		updates := node.routeUpdates
		node.statsMu.RUnlock()

		totalSent += sent
		totalReceived += received
		totalUpdates += updates

		row := []string{
			string(node.id),
			strconv.Itoa(sent),
			strconv.Itoa(received),
			strconv.Itoa(updates),
		}
		table.Append(row)
	}

	// Add totals row
	totalRow := []string{
		"TOTAL",
		strconv.Itoa(totalSent),
		strconv.Itoa(totalReceived),
		strconv.Itoa(totalUpdates),
	}
	table.Append(totalRow)

	table.Render()
	fmt.Println()
}

// getActiveNodes returns a slice of all active nodes
func getActiveNodes() []*Node {
	nodesMutex.RLock()
	defer nodesMutex.RUnlock()

	var activeNodes []*Node
	for _, node := range allNodes {
		if node.ctx.Err() == nil {
			activeNodes = append(activeNodes, node)
		}
	}
	return activeNodes
}

// discoverNeighbors attempts to discover and connect to neighbors based on routing table analysis
func (n *Node) discoverNeighbors() int {
	discovered := 0
	n.mu.RLock()
	routes := make(RoutingTable)
	maps.Copy(routes, n.routes)
	n.mu.RUnlock()

	// Look for 1-hop routes that aren't already direct neighbors
	for dest, route := range routes {
		if route.Distance == 1 && dest != n.id {
			// Check if we already have this as a direct neighbor
			n.mu.RLock()
			_, hasNeighbor := n.neighbors[dest]
			n.mu.RUnlock()

			if !hasNeighbor {
				// Try to establish direct connection
				nodesMutex.RLock()
				targetNode, exists := allNodes[dest]
				nodesMutex.RUnlock()

				if exists && targetNode.ctx.Err() == nil {
					n.AddNeighbor(dest, targetNode.port)
					targetNode.AddNeighbor(n.id, n.port)
					log.Printf("Node %s: Auto-discovered and connected to %s", n.id, dest)
					discovered++
				}
			}
		}
	}
	return discovered
}

// scanForNodes attempts to find other mesh nodes by scanning nearby ports.
// Current limitation: scans is limited to ~20 ports around the base port which is slow, limited and unreliable
// as it relies on simple port connectivity checks rather than mesh-specific discovery.
// need to figure a better approach to let each nodes communicate with each other 
func scanForNodes(basePort int, nodeID NodeID) []NodeID {
	var foundNodes []NodeID
	scanRange := 20 // Scan ~20 ports around the base port

	for offset := -scanRange; offset <= scanRange; offset++ {
		port := basePort + offset
		if port <= 0 || port > 65535 {
			continue
		}

		// Try to connect to this port to see if there's a mesh node
		addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}

		conn, err := net.DialUDP("udp", nil, addr)
		if err != nil {
			continue
		}

		// Send a simple discovery message
		discoveryMsg := fmt.Sprintf(`{"type":"discovery","from":"%s"}`, nodeID)
		_, err = conn.Write([]byte(discoveryMsg))
		conn.Close()

		if err == nil {
			// Port responded, might be a mesh node
			// need a more sophisticated logic here, maybe a unique id?
			// each node broadcast a unique id the mesh understands
			// For now, just check if we know about this port
			nodesMutex.RLock()
			for id, node := range allNodes {
				if node.port == port && id != nodeID {
					foundNodes = append(foundNodes, id)
					break
				}
			}
			nodesMutex.RUnlock()
		}
	}

	return foundNodes
}

// interactiveMode provides a CLI for sending messages and viewing network state
func interactiveMode() {
	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("\n> ")
		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}

		parts := strings.Fields(input)
		if len(parts) == 0 {
			continue
		}

		command := strings.ToLower(parts[0])

		switch command {
		case "help", "h":
			printHelp()

		case "create", "c":
			if len(parts) < 3 {
				fmt.Println("Usage: create <nodeID> <port>")
				fmt.Println("Example: create E 9005")
				continue
			}
			nodeID := NodeID(strings.ToUpper(parts[1]))
			port, err := strconv.Atoi(parts[2])
			if err != nil {
				fmt.Printf("Invalid port number: %s\n", parts[2])
				continue
			}

			// Check if node already exists
			nodesMutex.RLock()
			_, exists := allNodes[nodeID]
			nodesMutex.RUnlock()

			if exists {
				fmt.Printf("Node %s already exists\n", nodeID)
				continue
			}

			// Create and start new node
			newNode := NewNode(nodeID, port)
			if err := newNode.Start(); err != nil {
				fmt.Printf("Failed to start node %s: %v\n", nodeID, err)
				// Remove from global map if start failed
				nodesMutex.Lock()
				delete(allNodes, nodeID)
				nodesMutex.Unlock()
				continue
			}

			fmt.Printf("Node %s created and started on port %d\n", nodeID, port)

		case "connect":
			if len(parts) < 3 {
				fmt.Println("Usage: connect <nodeA> <nodeB>")
				fmt.Println("Example: connect A E")
				continue
			}
			nodeAID := NodeID(strings.ToUpper(parts[1]))
			nodeBID := NodeID(strings.ToUpper(parts[2]))

			nodesMutex.RLock()
			nodeA, existsA := allNodes[nodeAID]
			nodeB, existsB := allNodes[nodeBID]
			nodesMutex.RUnlock()

			if !existsA || nodeA.ctx.Err() != nil {
				fmt.Printf("Node %s is not active\n", nodeAID)
				continue
			}
			if !existsB || nodeB.ctx.Err() != nil {
				fmt.Printf("Node %s is not active\n", nodeBID)
				continue
			}

			// Establish bidirectional connection
			nodeA.AddNeighbor(nodeBID, nodeB.port)
			nodeB.AddNeighbor(nodeAID, nodeA.port)
			fmt.Printf("Connected %s ←→ %s\n", nodeAID, nodeBID)

		case "send", "s":
			if len(parts) < 4 {
				fmt.Println("Usage: send <from> <to> <message>")
				fmt.Println("Example: send A C Hello from A!")
				continue
			}
			from := NodeID(strings.ToUpper(parts[1]))
			to := NodeID(strings.ToUpper(parts[2]))
			message := strings.Join(parts[3:], " ")

			nodesMutex.RLock()
			node, exists := allNodes[from]
			nodesMutex.RUnlock()

			if exists && node.ctx.Err() == nil {
				node.SendMessage(to, message)
			} else {
				fmt.Printf("Node %s is not active\n", from)
			}

		case "routes", "r":
			if len(parts) > 1 {
				nodeID := NodeID(strings.ToUpper(parts[1]))
				nodesMutex.RLock()
				node, exists := allNodes[nodeID]
				nodesMutex.RUnlock()

				if exists && node.ctx.Err() == nil {
					node.printRoutingTable()
				} else {
					fmt.Printf("Node %s is not active\n", nodeID)
				}
			} else {
				fmt.Println("\n=== All Routing Tables ===")
				activeNodes := getActiveNodes()
				for _, node := range activeNodes {
					node.printRoutingTable()
				}
			}

		case "stats", "statistics":
			activeNodes := getActiveNodes()
			printNetworkStatistics(activeNodes)

		case "status":
			fmt.Println("\n=== Node Status ===")
			nodesMutex.RLock()
			for _, node := range allNodes {
				status := "ACTIVE"
				if node.ctx.Err() != nil {
					status = "STOPPED"
				}
				fmt.Printf("Node %s: %s\n", node.id, status)
			}
			nodesMutex.RUnlock()
			fmt.Println()

		case "stop":
			if len(parts) < 2 {
				fmt.Println("Usage: stop <node>")
				fmt.Println("Example: stop B")
				continue
			}
			nodeID := NodeID(strings.ToUpper(parts[1]))
			nodesMutex.RLock()
			node, exists := allNodes[nodeID]
			nodesMutex.RUnlock()

			if exists && node.ctx.Err() == nil {
				node.Stop()
				fmt.Printf("Node %s stopped\n", nodeID)
			} else {
				fmt.Printf("Node %s is not active or doesn't exist\n", nodeID)
			}

		case "discover", "d":
			if len(parts) > 1 {
				// Discover for specific node
				nodeID := NodeID(strings.ToUpper(parts[1]))
				nodesMutex.RLock()
				node, exists := allNodes[nodeID]
				nodesMutex.RUnlock()

				if exists && node.ctx.Err() == nil {
					discovered := node.discoverNeighbors()
					fmt.Printf("Node %s discovered %d new neighbors\n", nodeID, discovered)
				} else {
					fmt.Printf("Node %s is not active\n", nodeID)
				}
			} else {
				// Discover for all active nodes
				totalDiscovered := 0
				activeNodes := getActiveNodes()
				for _, node := range activeNodes {
					discovered := node.discoverNeighbors()
					totalDiscovered += discovered
				}
				fmt.Printf("Network-wide discovery: %d new connections established\n", totalDiscovered)
			}

		case "scan":
			if len(parts) < 2 {
				fmt.Println("Usage: scan <nodeID>")
				fmt.Println("Example: scan A")
				continue
			}
			nodeID := NodeID(strings.ToUpper(parts[1]))
			nodesMutex.RLock()
			node, exists := allNodes[nodeID]
			nodesMutex.RUnlock()

			if !exists || node.ctx.Err() != nil {
				fmt.Printf("Node %s is not active\n", nodeID)
				continue
			}

			foundNodes := scanForNodes(node.port, nodeID)
			if len(foundNodes) > 0 {
				fmt.Printf("Node %s found nearby nodes: %v\n", nodeID, foundNodes)
				// Auto-connect option
				fmt.Print("Auto-connect to found nodes? (y/n): ")
				if scanner.Scan() {
					response := strings.ToLower(strings.TrimSpace(scanner.Text()))
					if response == "y" || response == "yes" {
						for _, foundID := range foundNodes {
							nodesMutex.RLock()
							foundNode := allNodes[foundID]
							nodesMutex.RUnlock()
							if foundNode != nil && foundNode.ctx.Err() == nil {
								node.AddNeighbor(foundID, foundNode.port)
								foundNode.AddNeighbor(nodeID, node.port)
								fmt.Printf("Connected %s ←→ %s\n", nodeID, foundID)
							}
						}
					}
				}
			} else {
				fmt.Printf("Node %s found no nearby nodes\n", nodeID)
			}

		case "demo":
			activeNodes := getActiveNodes()
			if len(activeNodes) >= 4 {
				fmt.Println("Running resilience demo with current nodes...")
				runDemo(activeNodes[:4]) // Use first 4 nodes for demo
			} else {
				fmt.Printf("Demo requires at least 4 nodes, but only %d are active\n", len(activeNodes))
			}

		case "quit", "q", "exit":
			fmt.Println("Exiting interactive mode...")
			return

		default:
			fmt.Printf("Unknown command: %s. Type 'help' for available commands.\n", command)
		}
	}
}

func printHelp() {
	printMutex.Lock()
	defer printMutex.Unlock()

	fmt.Println("\nAvailable Commands")
	fmt.Println("Node Management:")
	fmt.Println("  create <node> <port>      - Create a new node")
	fmt.Println("                              Example: create E 9005")
	fmt.Println("  stop <node>               - Stop a specific node")
	fmt.Println("                              Example: stop B")
	fmt.Println("  status                    - Show which nodes are active/stopped")
	fmt.Println()
	fmt.Println("Network Connections:")
	fmt.Println("  connect <nodeA> <nodeB>   - Connect two nodes bidirectionally")
	fmt.Println("                              Example: connect A E")
	fmt.Println("  discover [node]           - Auto-discover neighbors via routing analysis")
	fmt.Println("                              Example: discover A (or just discover for all)")
	fmt.Println("  scan <node>               - Scan nearby ports for mesh nodes")
	fmt.Println("                              Example: scan A")
	fmt.Println()
	fmt.Println("Communication:")
	fmt.Println("  send <from> <to> <msg>    - Send a message between nodes")
	fmt.Println("                              Example: send A C Hello!")
	fmt.Println()
	fmt.Println("Network Information:")
	fmt.Println("  routes [node] (or r)      - Show routing table(s)")
	fmt.Println("                              Example: routes A (or just routes for all)")
	fmt.Println("  stats                     - Show network statistics")
	fmt.Println()
	fmt.Println("Demonstration:")
	fmt.Println("  demo                      - Run resilience demo with current nodes")
	fmt.Println()
	fmt.Println("System:")
	fmt.Println("  help (or h)               - Show this help message")
	fmt.Println("  quit (or q, exit)         - Exit interactive mode")
	fmt.Println()
	fmt.Println("Note: Direct neighbors are marked with * in routing tables")
	fmt.Println()
}

// runDemo executes the full resilience demonstration
func runDemo(nodes []*Node) {
	nodeA, nodeB, nodeC, nodeD := nodes[0], nodes[1], nodes[2], nodes[3]

	// Let the mesh stabilize and learn the primary routes
	log.Println("Letting routes stabilize...")
	time.Sleep(8 * time.Second) // Increased to allow for at least two broadcast cycles

	// Print routing tables. A should now have a route to C.
	log.Println("Initial routing tables:")
	for _, node := range nodes {
		node.printRoutingTable()
	}

	// Show initial statistics
	printNetworkStatistics(nodes)

	// Test message routing on the primary path
	log.Println("Sending initial message A -> C")
	nodeA.SendMessage("C", "Hello C, this is A, going through our primary route!")
	time.Sleep(1 * time.Second)

	// Simulate node failure - stop B
	log.Println("SIMULATING NODE B FAILURE!")
	nodeB.Stop()
	log.Println("Node B has been stopped")

	// Wait for routes to expire AND for the new routes to be learned
	log.Println("Waiting for network to heal...")
	time.Sleep(20 * time.Second) // Wait for routes to expire and new ones to propagate

	// Print updated routing tables for the remaining nodes
	log.Println("Updated routing tables after healing:")
	for _, node := range []*Node{nodeA, nodeC, nodeD} {
		if node.ctx.Err() == nil {
			node.printRoutingTable()
		}
	}

	// Show updated statistics
	printNetworkStatistics(nodes)

	// Try to send the message again. It should now use the backup path through D.
	log.Println("Sending second message A -> C (should use backup route)")
	nodeA.SendMessage("C", "Hello again C, this is A. Can you still hear me on the backup route?")
	time.Sleep(2 * time.Second)
}

func main() {
	log.Println("MESH NETWORK RESILIENCE DEMO")

	// Create a resilient mesh: A is connected to B and D. C is connected to B and D.
	nodeA := NewNode("A", 9001)
	nodeB := NewNode("B", 9002)
	nodeC := NewNode("C", 9003)
	nodeD := NewNode("D", 9004)
	nodes := []*Node{nodeA, nodeB, nodeC, nodeD}

	// Start all nodes
	for _, node := range nodes {
		if err := node.Start(); err != nil {
			log.Fatalf("Failed to start node %s: %v", node.id, err)
		}
	}

	// Set up topology: A<->B, B<->C, A<->D, and the crucial redundant link D<->C

	nodeA.AddNeighbor("B", 9002)
	nodeA.AddNeighbor("D", 9004)

	nodeB.AddNeighbor("A", 9001)
	nodeB.AddNeighbor("C", 9003)

	nodeC.AddNeighbor("B", 9002)
	nodeC.AddNeighbor("D", 9004) // Redundant link

	nodeD.AddNeighbor("A", 9001)
	nodeD.AddNeighbor("C", 9003) // Redundant link

	// Run the full demo
	// runDemo(nodes)

	// Enter interactive mode
	log.Println("Interactive Mode")
	log.Println("Type 'help' for commands, 'quit' to exit.")
	time.Sleep(500 * time.Millisecond) // Brief pause to let logs settle
	interactiveMode()

	// Cleanup
	log.Println("Cleaning up...")
	nodesMutex.RLock()
	for _, node := range allNodes {
		if node.ctx.Err() == nil {
			node.Stop()
		}
	}
	nodesMutex.RUnlock()
}
