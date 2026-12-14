#!/usr/bin/perl

use strict;
use Test::More tests => 31;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
zop insert zkey1 10 7 create 11 0 0
member1
zop insert zkey1 20 0x0011 7
member2

zop update zkey1 30 7
member1
zop update zkey1 40 7 gt
member1
zop update zkey1 - 0xFF00 7
member2
zop update zkey1 - 0 | 0x01 7
member2
zop update zkey1 - 0 7
member2
zop update zkey1 15 0x01 7 lt
member2
zop update zkey1 45 0x01 7 gt noreply
member1
zop update zkey1 45 7 gt
member1

zop update zkey2 30 7
member1
set kvkey 0 0 6
datumx
zop update kvkey 30 7
member1
zop update zkey1 30 7
member9
zop update zkey1 30 7
member10
zop update zkey1 - 7
member1
zop update zkey1 35 7 gt
member1
zop update zkey1 45 7 lt
member1
zop update zkey1 40 7 gt
member1
zop update zkey1 16 7 lt
member2
zop update zkey1 - 1 | 0x01 7
member2
zop update zkey1 - 0 | 0x0101 7
member2
zop update zkey1 - 7 gt
member1
zop update zkey1 30 7 ge
member1
zop update zkey1 abc 7
member1
zop update zkey1 - 32 | 0xFF 7
member1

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
$cmd = "zop insert zkey1 20 0x0011 7"; $val = "member2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Success Cases
$cmd = "zop update zkey1 30 7"; $val = "member1"; $rst = "UPDATED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 40 7 gt"; $val = "member1"; $rst = "UPDATED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 - 0xFF00 7"; $val = "member2"; $rst = "UPDATED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 - 0 | 0x01 7"; $val = "member2"; $rst = "UPDATED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 - 0 7"; $val = "member2"; $rst = "UPDATED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 15 0x01 7 lt"; $val = "member2"; $rst = "UPDATED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 45 0x01 7 gt noreply"; $val = "member1"; $rst = "";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 45 7 gt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);

# Fail Cases
$cmd = "zop update zkey2 30 7"; $val = "member1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update kvkey 30 7"; $val = "member1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 30 7"; $val = "member9"; $rst = "NOT_FOUND_ELEMENT";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 30 7"; $val = "member10";
$rst = "CLIENT_ERROR bad data chunk";
mem_cmd_is($sock, $cmd, $val, $rst);
$rst = "ERROR unknown command";
Test::More::is(scalar(<$sock>), "$rst\r\n", "zop update : $rst");
$cmd = "zop update zkey1 - 7"; $val = "member1"; $rst = "NOTHING_TO_UPDATE";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 35 7 gt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 45 7 lt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 40 7 gt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 16 7 lt"; $val = "member2"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 - 1 | 0x01 7"; $val = "member2"; $rst = "EFLAG_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 - 0 | 0x0101 7"; $val = "member2"; $rst = "EFLAG_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop update zkey1 - 7 gt"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop update zkey1 30 7 ge"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop update zkey1 abc 7"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop update zkey1 - 32 | 0xFF 7"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
