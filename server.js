const { randomBytes } = require('node:crypto');
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { MongoClient, ObjectId } = require('mongodb');
const KEEP_SECONDS = 30*24*60*60; // chats are deleted from the database after 30 days
const DEFAULT_QUESTIONS = [ // used when no spy is waiting
	'What is the best thing that happened to you this week?',
	'If you could have dinner with anyone, living or dead, who would it be?',
	'What is a skill you wish you had learned earlier?',
	'Is it better to be a big fish in a small pond or a small fish in a big pond?',
	'What is the strangest thing you have ever eaten?',
	'If you could live anywhere in the world, where would it be and why?',
	'What is a small thing that always makes your day better?',
	'Would you rather be able to fly or be invisible?',
	'What is the best advice you have ever been given?',
	'What do you think the world will be like in 100 years?',
	'What is the most useless talent you have?',
	'Which fictional world would you most like to visit?'
];
const app = express();
const server = http.createServer(app);
const io = new Server(server, { pingInterval:10000, pingTimeout:10000 });
const client = new MongoClient(process.env.MONGODB_URI);
// A user's side is their position in users plus 1: strangers are 1 and 2, the spy (if there is one) is 3
const dbRooms = client.db().collection('rooms'); // { _id, users:[userHash, userHash, userHash], question, createdAt }
const dbMessages = client.db().collection('messages'); // { room:_id of the room, side, num, text, createdAt }
app.use(express.static('public'));
const users = new Map(); // userHash -> { hash, socket, spy, question, room, side, timer }, for users who are waiting or in a chat that is still going
const waitingStrangers = [];
const waitingSpies = [];
process.on('unhandledRejection', console.error); // a database error drops that one action instead of crashing the server
function sendStatus(user) {
	if(!user.socket) {
		return;
	}
	let status = 'waiting';
	let partnerOnline = false;
	let question;
	if(user.room) {
		status = user.room.ended? 'ended': 'chatting';
		// for a stranger this is the other stranger, for the spy it is both strangers
		const others = user.room.users.filter(member => member !== user && !member.question);
		partnerOnline = others.every(member => member.socket);
		question = user.room.question;
	}
	// the client keeps userHash to rejoin after a dropped connection
	user.socket.emit('status', { status, partnerOnline, userHash:user.hash, question });
}
// Sends the given messages, which start at position `start` in the chat. `user` only needs a socket, a side and a spy flag.
function sendMessages(user, start, messages) {
	if(!user.socket) {
		return;
	}
	const list = messages.map((message) => {
		let sender = 'stranger'+message.side;
		if(user.side < 3) {
			sender = message.side === user.side? 'you': 'stranger';
		}
		return { num:message.num, text:message.text, sender };
	});
	user.socket.emit('messages', { start, list });
}
// Takes the user out of the waiting list or their chat, and tells the others in the chat
function endChat(user) {
	clearTimeout(user.timer);
	users.delete(user.hash);
	if(waitingStrangers.includes(user)) {
		waitingStrangers.splice(waitingStrangers.indexOf(user), 1);
	}
	if(waitingSpies.includes(user)) {
		waitingSpies.splice(waitingSpies.indexOf(user), 1);
	}
	const room = user.room;
	if(!room) {
		return;
	}
	user.room = null;
	room.users = room.users.filter(member => member !== user); // the others keep their side numbers
	if(user.side < 3) { // the conversation is over when a stranger leaves. A spy leaving changes nothing for the strangers.
		room.ended = true;
	}
	for(const member of room.users) {
		sendStatus(member);
	}
}
// The page posts its userHash here when it is closed or reloaded (navigator.sendBeacon)
app.post('/leave', express.text(), (req, res) => {
	const user = users.get(String(req.body));
	if(user) {
		endChat(user);
	}
	res.end();
});
io.on('connection', (socket) => {
	let user = null;
	socket.on('join', async ({ userHash, seen, question } = {}) => {
		seen = Number(seen) || 0;
		const returning = users.get(userHash);
		if(returning) {
			// Back on a new connection, still waiting or in a chat that is still going
			user = returning;
			clearTimeout(user.timer);
			user.socket = socket;
			if(!user.room) {
				sendStatus(user);
				return;
			}
			const room = user.room;
			sendMessages(user, seen, await dbMessages.find({ room:room.id }).sort({ _id:1 }).skip(seen).toArray());
			for(const member of room.users) { // lets the others know we have returned
				sendStatus(member);
			}
			return;
		}
		if(userHash) {
			// No longer in a chat that is still going: if they were in one, show what they missed
			const hash = String(userHash); // String() stops a client sending a query like { $ne:null }
			const saved = await dbRooms.findOne({ users:hash });
			if(saved) {
				const side = saved.users.indexOf(hash) + 1;
				sendMessages({ socket, side }, seen, await dbMessages.find({ room:saved._id }).sort({ _id:1 }).skip(seen).toArray());
				socket.emit('status', { status:'ended', partnerOnline:false, question:saved.question }); // after the messages, because the client disconnects when it sees this
				return;
			}
		}
		if(user) { // this socket is already waiting
			return;
		}
		question = typeof question === 'string'? question.trim().slice(0, 200): '';
		user = { socket, question };
		do {
			user.hash = randomBytes(32).toString('base64url');
		} while(users.has(user.hash));
		users.set(user.hash, user);
		if(question) { // a spy waits until two strangers are paired
			user.question = question;
			waitingSpies.push(user);
			sendStatus(user);
			return;
		}
		const partner = waitingStrangers.find(other => other.karma == user.karma);
		if(!partner) {
			waitingStrangers.push(user);
			sendStatus(user);
			return;
		}
		waitingStrangers.splice(waitingStrangers.indexOf(partner), 1);
		const members = [user, partner];
		const spyIndex = waitingSpies.findIndex(other => other.karma == user.karma); // The spy who has waited longest
		if(spyIndex !== -1) {
			members.push(waitingSpies.splice(spyIndex, 1)[0]);
		}
		let opener = DEFAULT_QUESTIONS[Math.random()*DEFAULT_QUESTIONS.length|0];
		if(members[2]) {
			opener = members[2].question;
		}
		const room = { id:new ObjectId(), question:opener, users:members, ended:false, count:0, queue:Promise.resolve() };
		for(let i = 0; i < members.length; i++) {
			members[i].room = room;
			members[i].side = i+1;
		}
		await dbRooms.insertOne({ _id:room.id, users:members.map(member => member.hash), question:opener, createdAt:new Date() });
		for(const member of room.users) {
			sendStatus(member);
		}
	});
	socket.on('send', ({ num, text } = {}) => {
		if(!user || user.question || !user.room || user.room.ended) { // a spy only watches
			return;
		}
		if(!Number.isInteger(num) || typeof text !== 'string' || !text.trim()) {
			return;
		}
		const room = user.room;
		// One message at a time per room, so the order in the database is the order people see
		room.queue = room.queue.then(async () => {
			if(room.ended) {
				return;
			}
			const message = { room:room.id, side:user.side, num, text:text.slice(0, 1000), createdAt:new Date() };
			try {
				await dbMessages.insertOne(message);
			} catch(err) {
				if(err.code === 11000) { // a repeat: clients resend unconfirmed messages after reconnecting
					return;
				}
				throw err;
			}
			const index = room.count++;
			for(const member of room.users) {
				sendMessages(member, index, [message]);
			}
		}).catch(console.error);
	});
	socket.on('disconnect', (reason) => {
		if(!user || user.socket !== socket) { // never joined, or already back on a newer connection
			return;
		}
		user.socket = null;
		if(reason === 'client namespace disconnect' || !user.room) { // pressed Stop, or lost connection while still waiting
			endChat(user);
			return;
		}
		// Lost connection in a room: hold it open for a minute
		for(const member of user.room.users) { // lets the others know we are gone
			sendStatus(member);
		}
		user.timer = setTimeout(() => endChat(user), 60000);
	});
});
// Connect and set up the indexes before accepting anyone
client.connect().then(async () => {
	await dbRooms.createIndex({ users:1 }); // finds the chat a returning user was in
	await dbMessages.createIndex({ room:1, side:1, num:1 }, { unique:true }); // blocks repeats, and finds a room's messages quickly
	await dbMessages.createIndex({ createdAt:1 }, { expireAfterSeconds:KEEP_SECONDS });
	await dbRooms.createIndex({ createdAt:1 }, { expireAfterSeconds:KEEP_SECONDS });
	const port = process.env.PORT || 3000;
	server.listen(port, () => console.log('Running on port '+port));
}).catch((err) => {
	console.error(err);
	process.exit(1);
});
