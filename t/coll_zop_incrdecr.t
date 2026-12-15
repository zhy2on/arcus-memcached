#!/usr/bin/perl

use strict;
use Test::More tests => 34;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
zop insert zkey1 10 7 create 11 0 0
member1
zop insert zkey1 1.5 0x01 7
member2

zop incr zkey1 7 5
member1
zop decr zkey1 7 20
member1
zop incr zkey1 7 -2.5
member1
zop decr zkey1 7 1e3
member1
zop incr zkey1 7 0.1
member2
zop incr zkey1 7 0.2 0.1
member3
zop incr zkey1 7 0.2 0.1
member3
zop decr zkey1 7 10 100 0x0F
member4
zop decr zkey1 7 10 100 0x0F
member4
zop incr zkey1 0 5 0

zop incr zkey1 0 5

zop incr zkey1 7 inf
member1
zop incr zkey1 7 1 0 0x01 noreply
member5
zop incr zkey1 7 1
member5

zop incr zkey2 7 1
member1
set kvkey 0 0 6
datumx
zop incr kvkey 7 1
member1
zop incr zkey1 7 1
member9
zop decr zkey1 7 inf
member1
zop incr zkey1 7 1
member10
zop incr zkey1 7 abc
zop incr zkey1 7 nan
zop incr zkey1 7 0x10
zop incr zkey1 -1 1
zop incr zkey1 7 1 abc
zop incr zkey1 7 1 0 0xZZ
zop incr zkey1 7 1 0 0x01 extra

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
$cmd = "zop insert zkey1 10 7 create 11 0 0"; $val = "member1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 1.5 0x01 7"; $val = "member2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop incr zkey1 7 5"; $val = "member1"; $rst = "15";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop decr zkey1 7 20"; $val = "member1"; $rst = "-5";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 -2.5"; $val = "member1"; $rst = "-7.5";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop decr zkey1 7 1e3"; $val = "member1"; $rst = "-1007.5";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 0.1"; $val = "member2"; $rst = "1.6";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 0.2 0.1"; $val = "member3"; $rst = "0.1";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 0.2 0.1"; $val = "member3"; $rst = "0.30000000000000004";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop decr zkey1 7 10 100 0x0F"; $val = "member4"; $rst = "100";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop decr zkey1 7 10 100 0x0F"; $val = "member4"; $rst = "90";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 0 5 0\r\n"; $val = ""; $rst = "0"; # empty member
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 0 5\r\n"; $val = ""; $rst = "5";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 inf"; $val = "member1"; $rst = "inf";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 1 0 0x01 noreply"; $val = "member5"; $rst = "";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 1"; $val = "member5"; $rst = "1";
mem_cmd_is($sock, $cmd, $val, $rst);

# Fail Cases
$cmd = "zop incr zkey2 7 1"; $val = "member1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr kvkey 7 1"; $val = "member1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 1"; $val = "member9"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop decr zkey1 7 inf"; $val = "member1";
$rst = "CLIENT_ERROR resulting score is not a number";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop incr zkey1 7 1"; $val = "member10";
$rst = "CLIENT_ERROR bad data chunk";
mem_cmd_is($sock, $cmd, $val, $rst);
$rst = "ERROR unknown command";
Test::More::is(scalar(<$sock>), "$rst\r\n", "zop incr : $rst");
$cmd = "zop incr zkey1 7 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop incr zkey1 7 nan"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop incr zkey1 7 0x10"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop incr zkey1 -1 1"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop incr zkey1 7 1 abc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop incr zkey1 7 1 0 0xZZ"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop incr zkey1 7 1 0 0x01 extra"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
