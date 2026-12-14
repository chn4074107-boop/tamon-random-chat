const path = require('path');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: true } });
const PORT = process.env.PORT || 3000;
const queue = [];
const profiles = new Map();
const partners = new Map();
const blocked = new Map(); // clientKey -> Set of blocked clientKeys
const lastMessageAt = new Map();

app.use(express.static(path.join(__dirname, 'public')));
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/health', (_req, res) => res.json({ ok: true }));

function removeFromQueue(id) {
  const i = queue.findIndex(entry => entry.id === id);
  if (i !== -1) queue.splice(i, 1);
}

function accepts(searcher, candidateProfile) {
  return searcher.mode !== 'oshi' || candidateProfile.oshi === searcher.targetOshi;
}

function isBlocked(a, b) {
  const aKey = profiles.get(a)?.clientKey;
  const bKey = profiles.get(b)?.clientKey;
  return !!(aKey && bKey &&
    (blocked.get(aKey)?.has(bKey) || blocked.get(bKey)?.has(aKey)));
}

function canPair(a, b, mode, targetOshi) {
  if (a === b || !profiles.has(a) || !profiles.has(b) ||
      partners.has(a) || partners.has(b) || isBlocked(a, b)) return false;
  if (mode === 'oshi') return profiles.get(b).oshi === targetOshi;
  return true;
}

function enqueue(socket, options = {}) {
  const profile = profiles.get(socket.id);
  if (!profile) return;
  removeFromQueue(socket.id);
  const mode = options.mode === 'oshi' ? 'oshi' : 'random';
  const targetOshi = String(options.targetOshi || '');
  const search = { id: socket.id, mode, targetOshi };
  const index = queue.findIndex(entry =>
    canPair(socket.id, entry.id, mode, targetOshi) &&
    accepts(search, profiles.get(entry.id)) &&
    accepts(entry, profile));
  if (index === -1) {
    queue.push(search);
    socket.emit('searching');
    return;
  }
  const peerId = queue.splice(index, 1)[0].id;
  partners.set(socket.id, peerId);
  partners.set(peerId, socket.id);
  const peer = profiles.get(peerId);
  const own = profiles.get(socket.id);
  io.to(socket.id).emit('matched', {
    peerLabel: peer.nickname,
    peerKey: peer.clientKey,
    peerOshi: peer.oshi
  });
  io.to(peerId).emit('matched', {
    peerLabel: own.nickname,
    peerKey: own.clientKey,
    peerOshi: own.oshi
  });
}

function endChat(id, notifyPeer = true) {
  removeFromQueue(id);
  const peerId = partners.get(id);
  partners.delete(id);
  if (peerId) {
    partners.delete(peerId);
    if (notifyPeer) io.to(peerId).emit('peer-left');
  }
  return peerId;
}

io.on('connection', socket => {
  socket.on('profile', data => {
    const nickname = String(data?.nickname || '').trim().replace(/[<>]/g, '').slice(0, 12);
    const allowed = ['후쿠하라 타몬','사카구치 오우리','타치바나 케이토','이시바시 나츠키','카이 린타로','키노시타 우타게','이노우에 아스카','기타/여러명'];
    const oshi = allowed.includes(data?.oshi) ? data.oshi : '기타/여러명';
    const clientKey = String(data?.clientKey || '').slice(0, 80);
    if (!nickname) { socket.emit('notice', '닉네임을 입력해 주세요.'); return; }
    if (!/^[a-zA-Z0-9_-]{12,80}$/.test(clientKey)) {
      socket.emit('notice', '브라우저 식별 정보를 확인할 수 없습니다. 새로고침 후 다시 시도해 주세요.');
      return;
    }
    profiles.set(socket.id, { nickname, oshi, clientKey });
    const incoming = Array.isArray(data?.blockedKeys) ? data.blockedKeys : [];
    const saved = blocked.get(clientKey) || new Set();
    incoming.slice(0, 500).forEach(key => {
      if (typeof key === 'string' && /^[a-zA-Z0-9_-]{12,80}$/.test(key) && key !== clientKey) saved.add(key);
    });
    blocked.set(clientKey, saved);
    socket.emit('profile-ok');
  });

  socket.on('find', options => enqueue(socket, options || {}));
  socket.on('cancel-search', () => { removeFromQueue(socket.id); socket.emit('search-cancelled'); });

  socket.on('message', data => {
    const peerId = partners.get(socket.id);
    const text = String(data?.text || '').trim().slice(0, 500);
    if (!peerId || !text) return;
    const now = Date.now();
    if (now - (lastMessageAt.get(socket.id) || 0) < 650) return;
    lastMessageAt.set(socket.id, now);
    const sender = profiles.get(socket.id);
    const nickname = sender?.nickname || '익명';
    const oshi = sender?.oshi || '기타/여러명';
    socket.emit('message', { nickname, text, oshi, from: 'me' });
    io.to(peerId).emit('message', { nickname, text, oshi, from: 'peer' });
  });

  socket.on('leave', () => endChat(socket.id, true));

  socket.on('block', () => {
    const peerId = partners.get(socket.id);
    const ownKey = profiles.get(socket.id)?.clientKey;
    const peerKey = profiles.get(peerId)?.clientKey;
    if (ownKey && peerKey) {
      const list = blocked.get(ownKey) || new Set();
      list.add(peerKey);
      blocked.set(ownKey, list);
      socket.emit('blocked-list-updated', Array.from(list));
    }
    endChat(socket.id, true);
  });

  socket.on('unblock', data => {
    const ownKey = profiles.get(socket.id)?.clientKey;
    const peerKey = String(data?.peerKey || '');
    if (!ownKey || !/^[a-zA-Z0-9_-]{12,80}$/.test(peerKey)) return;
    blocked.get(ownKey)?.delete(peerKey);
    socket.emit('blocked-list-updated', Array.from(blocked.get(ownKey) || []));
  });

  socket.on('report', data => {
    const peerId = partners.get(socket.id);
    const reason = String(data?.reason || '').trim().slice(0, 300);
    console.warn('[REPORT]', {
      reporter: profiles.get(socket.id)?.nickname || 'unknown',
      reported: profiles.get(peerId)?.nickname || 'unknown',
      reason,
      at: new Date().toISOString()
    });
    endChat(socket.id, true);
    socket.emit('notice', '신고 내용이 서버 로그에 기록되었습니다. 운영자가 상시 확인하는 시스템은 아닙니다.');
  });

  socket.on('disconnect', () => {
    endChat(socket.id, true);
    profiles.delete(socket.id);
    lastMessageAt.delete(socket.id);
  });
});

server.listen(PORT, () => console.log(`Chat server listening on ${PORT}`));
