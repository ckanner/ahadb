-- Synthetic, intentionally small and shared by the two native databases.
-- Reused project and task numbers across tenants are an isolation test.
CREATE TABLE spaces(t int, w int, live int, team int, PRIMARY KEY(t,w));
CREATE TABLE projects(t int, p int, w int, live int, PRIMARY KEY(t,p));
CREATE TABLE roots(t int, p int, r int, w int, PRIMARY KEY(t,p,r));
CREATE TABLE owners(t int, w int, u int, PRIMARY KEY(t,w,u));
CREATE TABLE members(t int, w int, u int, kind text, resource int,
                     permission text, active int, derived int);
CREATE TABLE chats(t int, task int, w int, p int, creator int, origin int, audience text,
                   PRIMARY KEY(t,task));
CREATE TABLE tickets(t int, k int, p int, u int, live int, expires int, chats int, selected int,
                     PRIMARY KEY(t,k));

INSERT INTO spaces VALUES (2,20,1,1),(2,21,1,0),(2,22,0,1),(12,20,1,1);
INSERT INTO projects VALUES (2,200,20,1),(2,201,21,1),(2,202,20,1),
                            (2,203,22,1),(2,204,20,0),(12,200,20,1);
INSERT INTO roots VALUES (2,200,1,20),(2,200,2,20),(2,202,3,20),(2,202,4,21),
                         (12,200,1,20);
INSERT INTO owners VALUES (2,20,6),(2,22,6),(12,20,3);
INSERT INTO members VALUES
  (2,20,3,'project',200,'write',1,0),
  (2,20,4,'project',200,'read',1,0),
  (2,20,5,'space',20,'read',1,0),
  (2,20,5,'project',200,'write',0,0),
  (2,20,7,'root',1,'read',1,0),
  (2,20,7,'root',2,'write',1,0),
  (2,20,8,'project',200,'read',1,1),
  (2,20,9,'project',201,'write',1,0),
  (2,21,5,'project',201,'read',1,0),
  (12,20,9,'project',200,'write',1,0);
INSERT INTO chats VALUES
  (2,1,20,200,3,4,NULL), (2,2,20,200,3,4,'organization'),
  (2,3,20,200,3,NULL,'private'), (2,4,21,201,3,NULL,NULL),
  (2,5,20,202,6,NULL,'organization'), (2,6,22,203,6,NULL,'organization'),
  (2,7,20,204,6,NULL,'organization'), (12,1,20,200,3,4,NULL),
  (12,2,20,200,3,4,'organization');
-- Verified ticket facts at logical time 100. Zero selection means all chats.
INSERT INTO tickets VALUES
  (2,31,200,8,1,110,1,0), (2,32,200,8,1,100,1,0),
  (2,33,200,8,0,110,1,0), (2,34,200,8,1,110,0,0),
  (2,35,200,8,1,110,1,1), (2,36,201,8,1,110,1,0),
  (2,37,200,8,1,110,1,2);
CREATE TABLE probes(name text PRIMARY KEY,t int,w int,p int,task int,u int,k int);
