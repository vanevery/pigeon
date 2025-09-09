// We need the file system here
var fs = require('fs');

var Datastore = require('nedb');
let db = new Datastore({ filename: 'comments.db' , autoload: true});
let db2 = new Datastore({ filename: 'recordings.db' , autoload: true});

				
// Express is a node module for building HTTP servers
var express = require('express');
var app = express();

// Tell Express to look in the "public" folder for any files first
app.use(express.static('public'));

// If the user just goes to the "route" / then run this function
app.get('/', function (req, res) {
  res.send('Hello World!')
});

// Here is the actual HTTP server 
// In this case, HTTPS (secure) server
var https = require('https');

// Security options - key and certificate
var options = {
  key: fs.readFileSync('/etc/letsencrypt/live/liveweb.itp.io/privkey.pem'),
  cert: fs.readFileSync('/etc/letsencrypt/live/liveweb.itp.io/fullchain.pem')
};

// We pass in the Express object and the options object
var httpServer = https.createServer(options, app);

// Default HTTPS port
httpServer.listen(443);

/* 
This server simply keeps track of the peers all in one big "room"
and relays signal messages back and forth.
*/

let peers = [];

// WebSocket Portion
// WebSockets work with the HTTP server
var io = require('socket.io')(httpServer);

// Register a callback function to run when we have an individual connection
// This is run for each individual user that connects
io.sockets.on('connection', 

	// We are given a websocket object in our function
	function (socket) {
	
		peers.push({socket: socket});
		console.log("We have a new client: " + socket.id + " peers length: " + peers.length);
		
		io.emit("count", peers.length);
		
		//db.find({}, function(err, docs) {
		db.find({}).sort({ ts: 1 }).exec(function (err, docs) {	
			for (let i = 0; i < docs.length; i++) {
				socket.emit("comment", docs[i].comment);
			}

		});

		db2.find({}).sort({ ts: 1 }).exec(function (err, docs) {	
			for (let i = 0; i < docs.length; i++) {
				socket.emit("recording", docs[i].filename);
			}

		});

		socket.on('list', function() {
			let ids = [];
			for (let i = 0; i < peers.length; i++) {
				ids.push(peers[i].socket.id);
			}
			console.log("ids length: " + ids.length);
			socket.emit('listresults', ids);			
		});
		
		// Relay signals back and forth
		socket.on('signal', (to, from, data) => {
			//console.log("SIGNAL", to, data);
			let found = false;
			for (let i = 0; i < peers.length; i++) {
				//console.log(peers[i].socket.id, to);
				if (peers[i].socket.id == to) {
					//console.log("Found Peer, sending signal");
					peers[i].socket.emit('signal', to, from, data);
					found = true;
					break;
				}				
			}	
			if (!found) {
				//console.log("never found peer");
			}
		});

		socket.on("comment", function(data) {
			let datatoinsert = {"comment":data, "ts":Date.now()};
			db.insert(datatoinsert, function(err, newrecord) {
				//if (!err) {
					console.log(newrecord + " inserted");
				//}
			});
			io.emit("comment",data);
		});

		socket.on("recording", function(data) {

			let filename = "recording/recording_" + Date.now() + "_" + (Math.random()*4000) + ".webm";
			fs.writeFile(__dirname + '/public/' + filename, data, function(err){
				if (err) console.log(err);
				console.log("It's saved!")
			});

			let datatostore = {"filename": filename, "ts": Date.now()};
			db2.insert(datatostore,function(err, docs) {
				console.log(docs);
			});

			socket.emit("recording",filename);

		});
		
		socket.on('disconnect', function() {
			console.log("Client has disconnected " + socket.id);
		    io.emit('peer_disconnect', socket.id);
			for (let i = 0; i < peers.length; i++) {
				if (peers[i].socket.id == socket.id) {
					peers.splice(i,1);
				}
			}		
			io.emit("count", peers.length);	
		});
	}
);