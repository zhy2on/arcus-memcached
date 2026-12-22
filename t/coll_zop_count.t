#!/usr/bin/perl

use strict;
use Test::More tests => 35;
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
zop create zkey2 11 0 0

zop count zkey1 5
zop count zkey1 1..5
zop count zkey1 5..1
zop count zkey1 -inf..inf
zop count zkey1 -inf
zop count zkey1 1..9 0 EQ 0x01
zop count zkey1 1..9 0 NE 0x01
zop count zkey1 3..4
zop count zkey2 -inf..inf

zop count zkey3 5
set kvkey 0 0 6
datumx
zop count kvkey 5
zop count zkey1
zop count zkey1 abc
zop count zkey1 1..abc
zop count zkey1 nan
zop count zkey1 5 asc
zop count zkey1 5 0 EQ
zop count zkey1 5 0 XX 0x01
zop count zkey1 5 0 EQ 0x01 xx

delete kvkey
delete zkey1
delete zkey2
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
$cmd = "zop create zkey2 11 0 0"; $rst = "CREATED";
mem_cmd_is($sock, $cmd, "", $rst);

# Success Cases
$cmd = "zop count zkey1 5"; $rst = "COUNT=3";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 1..5"; $rst = "COUNT=5";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5..1"; $rst = "COUNT=5";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 -inf..inf"; $rst = "COUNT=8";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 -inf"; $rst = "COUNT=1";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 1..9 0 EQ 0x01"; $rst = "COUNT=2";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 1..9 0 NE 0x01"; $rst = "COUNT=4";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 3..4"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey2 -inf..inf"; $rst = "COUNT=0";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop count zkey3 5"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop count kvkey 5"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 1..abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 nan"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5 asc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5 0 EQ"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5 0 XX 0x01"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop count zkey1 5 0 EQ 0x01 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey2"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
