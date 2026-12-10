import sys
from socket import *
from constMP import *
import threading
import random
import time
import pickle
from requests import get

offset = int(sys.argv[1]) if len(sys.argv) > 1 else 0
udp_port = PEER_UDP_PORT + offset
tcp_port = PEER_TCP_PORT + offset

handShakeCount = 0
myself = -1
PEERS = []

sendSocket = socket(AF_INET, SOCK_DGRAM)
recvSocket = socket(AF_INET, SOCK_DGRAM)
recvSocket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
recvSocket.bind(('0.0.0.0', udp_port))

serverSock = socket(AF_INET, SOCK_STREAM)
serverSock.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
serverSock.bind(('0.0.0.0', tcp_port))
serverSock.listen(1)

logical_clock = 0
request_queue = []
last_seen_clock = {}
log_list = []
state_lock = threading.Lock()

def get_public_ip():
  ipAddr = get('https://api.ipify.org').content.decode('utf8')
  print('My public IP address is: {}'.format(ipAddr))
  return ipAddr

def registerWithGroupManager():
  clientSock = socket(AF_INET, SOCK_STREAM)
  print('Connecting to group manager: ', (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))
  clientSock.connect((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))
  ipAddr = get_public_ip()
  req = {"op": "register", "ipaddr": ipAddr, "tcp_port": tcp_port, "udp_port": udp_port}
  msg = pickle.dumps(req)
  print('Registering with group manager: ', req)
  clientSock.send(msg)
  clientSock.close()

def getListOfPeers():
  clientSock = socket(AF_INET, SOCK_STREAM)
  print('Connecting to group manager: ', (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))
  clientSock.connect((GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT))
  req = {"op": "list"}
  msg = pickle.dumps(req)
  print('Getting list of peers from group manager: ', req)
  clientSock.send(msg)
  msg = clientSock.recv(2048)
  peers_list = pickle.loads(msg)
  print('Got list of peers: ', peers_list)
  clientSock.close()
  return peers_list

def broadcast_message(msg):
  msgPack = pickle.dumps(msg)
  for peer in PEERS:
    sendSocket.sendto(msgPack, (peer[0], peer[2]))

def process_queue_delivery():
  global request_queue
  global log_list
  while len(request_queue) > 0:
    head_clock, head_sender, head_msg_num = request_queue[0]
    can_deliver = True
    for peer_id in range(N):
      peer_clock = last_seen_clock.get(peer_id, 0)
      if peer_clock < head_clock or (peer_clock == head_clock and peer_id < head_sender):
        can_deliver = False
        break
    if can_deliver:
      request_queue.pop(0)
      log_list.append((head_sender, head_msg_num))
      print('Delivered message ' + str(head_msg_num) + ' from process ' + str(head_sender))
    else:
      break

class MsgHandler(threading.Thread):
  def __init__(self, sock):
    threading.Thread.__init__(self)
    self.sock = sock

  def run(self):
    global handShakeCount
    global logical_clock
    global last_seen_clock
    global request_queue
    global log_list

    print('Handler is ready. Waiting for the handshakes...')

    while handShakeCount < N:
      msgPack = self.sock.recv(2048)
      msg = pickle.loads(msgPack)
      if msg[0] == 'READY':
        handShakeCount = handShakeCount + 1
        print('--- Handshake received: ', msg[1])

    print('Secondary Thread: Received all handshakes. Entering the loop to receive messages.')

    stopCount = 0
    while True:
      msgPack = self.sock.recv(2048)
      msg = pickle.loads(msgPack)
      msg_type = msg[0]

      if msg_type == 'MSG':
        _, msg_clock, sender_id, msg_number = msg
        with state_lock:
          logical_clock = max(logical_clock, msg_clock) + 1
          last_seen_clock[sender_id] = max(last_seen_clock.get(sender_id, 0), msg_clock)
          request_queue.append((msg_clock, sender_id, msg_number))
          request_queue.sort(key=lambda item: (item[0], item[1]))
          logical_clock = logical_clock + 1
          ack_clock = logical_clock

        ack_msg = ('ACK', ack_clock, myself)
        broadcast_message(ack_msg)

        with state_lock:
          process_queue_delivery()

      elif msg_type == 'ACK':
        _, ack_clock, sender_id = msg
        with state_lock:
          logical_clock = max(logical_clock, ack_clock) + 1
          last_seen_clock[sender_id] = max(last_seen_clock.get(sender_id, 0), ack_clock)
          process_queue_delivery()

      elif msg_type == 'STOP':
        _, stop_clock, sender_id = msg
        with state_lock:
          logical_clock = max(logical_clock, stop_clock) + 1
          last_seen_clock[sender_id] = max(last_seen_clock.get(sender_id, 0), stop_clock)
          stopCount = stopCount + 1
          process_queue_delivery()
        if stopCount == N and len(request_queue) == 0:
          break

      elif msg_type == -1:
        with state_lock:
          stopCount = stopCount + 1
          process_queue_delivery()
        if stopCount == N and len(request_queue) == 0:
          break

    logFile = open('logfile' + str(myself) + '.log', 'w')
    with state_lock:
      logFile.writelines(str(log_list))
    logFile.close()

    print('Sending the list of messages to the server for comparison...')
    clientSock = socket(AF_INET, SOCK_STREAM)
    clientSock.connect((SERVER_ADDR, SERVER_PORT))
    with state_lock:
      msgPack = pickle.dumps(log_list)
    clientSock.send(msgPack)
    clientSock.close()

    handShakeCount = 0
    exit(0)

def waitToStart():
  (conn, addr) = serverSock.accept()
  msgPack = conn.recv(1024)
  msg = pickle.loads(msgPack)
  myself_id = msg[0]
  nMsgs_count = msg[1]
  conn.send(pickle.dumps('Peer process ' + str(myself_id) + ' started.'))
  conn.close()
  return (myself_id, nMsgs_count)

registerWithGroupManager()

while 1:
  print('Waiting for signal to start...')
  (myself, nMsgs) = waitToStart()
  print('I am up, and my ID is: ', str(myself))

  if nMsgs == 0:
    print('Terminating.')
    exit(0)

  with state_lock:
    logical_clock = 0
    request_queue = []
    last_seen_clock = {}
    log_list = []
    handShakeCount = 0

  msgHandler = MsgHandler(recvSocket)
  msgHandler.start()
  print('Handler started')

  PEERS = getListOfPeers()

  for peer in PEERS:
    print('Sending handshake to ', (peer[0], peer[2]))
    msg = ('READY', myself)
    msgPack = pickle.dumps(msg)
    sendSocket.sendto(msgPack, (peer[0], peer[2]))

  print('Main Thread: Sent all handshakes. handShakeCount=', str(handShakeCount))

  while (handShakeCount < N):
    pass

  for msgNumber in range(0, nMsgs):
    time.sleep(random.randrange(10, 100) / 1000)
    with state_lock:
      logical_clock = logical_clock + 1
      msg_clock = logical_clock
      last_seen_clock[myself] = max(last_seen_clock.get(myself, 0), msg_clock)

    msg = ('MSG', msg_clock, myself, msgNumber)
    broadcast_message(msg)
    print('Sent message ' + str(msgNumber))

  with state_lock:
    logical_clock = logical_clock + 1
    stop_clock = logical_clock
    last_seen_clock[myself] = max(last_seen_clock.get(myself, 0), stop_clock)

  stop_msg = ('STOP', stop_clock, myself)
  broadcast_message(stop_msg)
