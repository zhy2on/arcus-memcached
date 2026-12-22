#!/usr/bin/perl

use strict;
use Test::More tests => 41;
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
zop insert zkey1 3 2
m3
zop insert zkey1 4 0x01 2
m4
zop insert zkey1 5 2
m5
zop insert zkey1 6 2
m6
zop insert zkey1 7 2
m7
zop insert zkey1 8 2
m8
zop insert zkey2 1 2 create 11 0 0
m1

zop delbyscore zkey1 1..4 0 EQ 0x01
zop count zkey1 1..4
zop delbyscore zkey1 8..5 1
zop count zkey1 8
zop count zkey1 5..7
zop delbyscore zkey1 2 drop
getattr zkey1 count
zop delbyscore zkey1 3 noreply
getattr zkey1 count
zop delbyscore zkey1 5..7 1 drop noreply
zop count zkey1 5
zop delbyscore zkey1 -inf..inf
getattr zkey1 count
zop delbyscore zkey2 1 drop
zop delbyscore zkey2 1
set kvkey 0 0 6
datumx
zop delbyscore kvkey 1
zop delbyscore zkey1 1
zop insert zkey1 1 0x01 2
m1
zop delbyscore zkey1 1 0 EQ 0x02
zop delbyscore zkey1
zop delbyscore zkey1 abc
zop delbyscore zkey1 1 0 XX 0x01
zop delbyscore zkey1 1 abc
zop delbyscore zkey1 1 1 2
zop delbyscore zkey1 1 drop 1
zop delbyscore zkey1 1 noreply drop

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
$cmd = "zop insert zkey1 3 2"; $val = "m3"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 4 0x01 2"; $val = "m4"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 2"; $val = "m5"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 6 2"; $val = "m6"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 7 2"; $val = "m7"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 8 2"; $val = "m8"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey2 1 2 create 11 0 0"; $val = "m1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop delbyscore zkey1 1..4 0 EQ 0x01"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 1..4"; $rst = "COUNT=2";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 8..5 1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 8"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5..7"; $rst = "COUNT=3";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 2 drop"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=4\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 3 noreply"; $rst = "";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=3\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 5..7 1 drop noreply"; $rst = "";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 -inf..inf"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=0\nEND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey2 1 drop"; $rst = "DELETED_DROPPED";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop delbyscore zkey2 1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delbyscore kvkey 1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 1"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 1 0x01 2"; $val = "m1"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop delbyscore zkey1 1 0 EQ 0x02"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 1 0 XX 0x01"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 1 1 2"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 1 drop 1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop delbyscore zkey1 1 noreply drop"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
