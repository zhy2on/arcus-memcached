#!/usr/bin/perl

use strict;
use Test::More tests => 33;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
get zkey2
zop insert zkey1 1 0x01 2 create 11 0 0
m1
zop insert zkey1 2.5 2
m2
zop insert zkey1 5 1
a
zop insert zkey1 5 1
b
zop insert zkey1 -inf 2
mn
zop insert zkey1 0 0

zop create zkey2 11 0 0

zop position zkey1 2 asc
m1
zop position zkey1 2 desc
m1
zop position zkey1 1 asc
b
zop position zkey1 1 desc
b
zop position zkey1 2 asc getscore
m2
zop position zkey1 2 desc getscore
mn
zop position zkey1 0 asc getscore


zop position zkey3 2 asc
m1
set kvkey 0 0 6
datumx
zop position kvkey 2 asc
m1
zop position zkey1 2 asc
m9
zop position zkey2 2 asc
m1
zop position zkey1 2 asc
m10
zop position zkey1 2
zop position zkey1 abc asc
zop position zkey1 -1 asc
zop position zkey1 2 xx
zop position zkey1 2 asc xx
zop position zkey1 2 asc getscore xx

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
$cmd = "zop insert zkey1 2.5 2"; $val = "m2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 1"; $val = "a"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 1"; $val = "b"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 -inf 2"; $val = "mn"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 0 0\r\n"; $val = ""; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop create zkey2 11 0 0"; $rst = "CREATED";
mem_cmd_is($sock, $cmd, "", $rst);

# Success Cases
# asc order: mn(-inf) ""(0) m1(1) m2(2.5) a(5) b(5)
$cmd = "zop position zkey1 2 asc"; $val = "m1"; $rst = "POSITION=2";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 2 desc"; $val = "m1"; $rst = "POSITION=3";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 1 asc"; $val = "b"; $rst = "POSITION=5";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 1 desc"; $val = "b"; $rst = "POSITION=0";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 2 asc getscore"; $val = "m2"; $rst = "POSITION=3 SCORE=2.5";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 2 desc getscore"; $val = "mn"; $rst = "POSITION=5 SCORE=-inf";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 0 asc getscore\r\n"; $val = ""; $rst = "POSITION=1 SCORE=0";
mem_cmd_is($sock, $cmd, $val, $rst);

# Fail Cases
$cmd = "zop position zkey3 2 asc"; $val = "m1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position kvkey 2 asc"; $val = "m1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 2 asc"; $val = "m9"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey2 2 asc"; $val = "m1"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop position zkey1 2 asc"; $val = "m10";
$rst = "CLIENT_ERROR bad data chunk";
mem_cmd_is($sock, $cmd, $val, $rst);
$rst = "ERROR unknown command";
Test::More::is(scalar(<$sock>), "$rst\r\n", "zop position : $rst");
$cmd = "zop position zkey1 2"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop position zkey1 abc asc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop position zkey1 -1 asc"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop position zkey1 2 xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop position zkey1 2 asc xx"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop position zkey1 2 asc getscore xx"; $rst = "CLIENT_ERROR bad command line format";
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
