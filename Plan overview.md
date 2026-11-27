Create a P2P mmo netcode engine for BeamNG. The engine should should be based on <https://github.com/BeamMP/BeamMP-Server>. Create a new folder in this one for the new server logic. You may need to look at or edit the other components of BeamMP.

How it should work is by treating every peer as a server and only collecting data for other players based on their distance to player and available bandwidth. This should allow a technically unlimited amount of players to be on one map as they self manage handoffs and connections.

- Each player should have at least three dynamic radiuses around them to help process the logic. 
- One radius should represent the concept of "Send me high frequency (real time) positional data"
- One radius should represent the concept of "Send me low frequency positional data"
- One radius should trigger gossiping to allow players to know another player that they don't know is nearby and how to make a connection to that player. (Work out the best way to not have too many open connections, but also don't ignore players that are near enough to effect your game)
- All messages should be passed with the positional data of their owners to allow eachother to work out what type of connection they should make.
- These radiuses should be managed by available bandwidth.
- Each player/server should respect the wishes of other player/servers radiuses (ie; don't send high frequency data to a player when you aren't within their high frequency radius etc)
- The connection objects used by the servers should be designed in a way to be interchangeable and ambiguous. They just feed us data and whether they are TCP or UDP or whatever is abstracted out.
- allow bootstrapping to a P2P swarm with a single address and key.
- keys should be used just to help keep different sessions on different maps.