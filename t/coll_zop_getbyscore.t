#!/usr/bin/perl

use strict;
use Test::More tests => 44;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
get zkey2
zop insert zkey1 1 0x01 2 create 11 0 0
m1
zop insert zkey1 2 0x02 2
m2
zop insert zkey1 5 0x01 1
a
zop insert zkey1 5 1
b
zop insert zkey1 5 0x03 1
c
zop insert zkey1 9 2
m9
zop insert zkey1 -inf 2
mn
zop insert zkey1 inf 2
mp
zop insert zkey2 3 2 create 11 0 0
m3

zop getbyscore zkey1 5
zop getbyscore zkey1 5 desc
zop getbyscore zkey1 5 desc 1
zop getbyscore zkey1 5 asc 1 1
zop getbyscore zkey1 1..5
zop getbyscore zkey1 5..1
zop getbyscore zkey1 -inf..inf
zop getbyscore zkey1 1..9 2 2
zop getbyscore zkey1 1..9 0 EQ 0x01
zop getbyscore zkey1 -inf
zop getbyscore zkey1 inf
zop getbyscore zkey1 9 delete
zop getbyscore zkey1 -inf..1 delete
zop getbyscore zkey1 inf drop
zop getbyscore zkey1 -inf..inf
zop getbyscore zkey2 3 drop

zop getbyscore zkey2 3
set kvkey 0 0 6
datumx
zop getbyscore kvkey 3
zop getbyscore zkey1 9
zop getbyscore zkey1 3..4
zop getbyscore zkey1 1..9 100 1
zop getbyscore zkey1 abc
zop getbyscore zkey1 1..abc
zop getbyscore zkey1 nan
zop getbyscore zkey1 0x10
zop getbyscore zkey1 1..5 asc
zop getbyscore zkey1 5 desc asc
zop getbyscore zkey1 5 1 2 3
zop getbyscore zkey1 5 xx

delete kvkey
delete zkey1
=cut

my $engine = shift;
my $server = get_memcached($engine);
my $sock = $server->sock;

my $cmd;
my $val;
my $rst;

# Initialize
$cmd = "get kvkey"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey1"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "get zkey2"; $rst = "END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 1 0x01 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 2 0x02 2"; $val = "m2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 0x01 1"; $val = "a"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 1"; $val = "b"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 0x03 1"; $val = "c"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 9 2"; $val = "m9"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 -inf 2"; $val = "mn"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 inf 2"; $val = "mp"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 3 2 create 11 0 0"; $val = "m3"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop getbyscore zkey1 5";
$rst = "VALUE 11 3
5 0x01 1 a
5 1 b
5 0x03 1 c
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5 desc";
$rst = "VALUE 11 3
5 0x03 1 c
5 1 b
5 0x01 1 a
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5 desc 1";
$rst = "VALUE 11 1
5 0x03 1 c
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5 asc 1 1";
$rst = "VALUE 11 1
5 1 b
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 1..5";
$rst = "VALUE 11 5
1 0x01 2 m1
2 0x02 2 m2
5 0x01 1 a
5 1 b
5 0x03 1 c
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5..1";
$rst = "VALUE 11 5
5 0x03 1 c
5 1 b
5 0x01 1 a
2 0x02 2 m2
1 0x01 2 m1
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 -inf..inf";
$rst = "VALUE 11 8
-inf 2 mn
1 0x01 2 m1
2 0x02 2 m2
5 0x01 1 a
5 1 b
5 0x03 1 c
9 2 m9
inf 2 mp
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 1..9 2 2";
$rst = "VALUE 11 2
5 0x01 1 a
5 1 b
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 1..9 0 EQ 0x01";
$rst = "VALUE 11 2
1 0x01 2 m1
5 0x01 1 a
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 -inf";
$rst = "VALUE 11 1
-inf 2 mn
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 inf";
$rst = "VALUE 11 1
inf 2 mp
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 9 delete";
$rst = "VALUE 11 1
9 2 m9
DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 -inf..1 delete";
$rst = "VALUE 11 2
-inf 2 mn
1 0x01 2 m1
DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 inf drop";
$rst = "VALUE 11 1
inf 2 mp
DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 -inf..inf";
$rst = "VALUE 11 4
2 0x02 2 m2
5 0x01 1 a
5 1 b
5 0x03 1 c
END";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey2 3 drop";
$rst = "VALUE 11 1
3 2 m3
DELETED_DROPPED";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop getbyscore zkey2 3"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop getbyscore kvkey 3"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 9"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 3..4"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 1..9 100 1"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 1..abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 nan"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 0x10"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 1..5 asc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5 desc asc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5 1 2 3"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop getbyscore zkey1 5 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
