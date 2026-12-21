#!/usr/bin/perl

use strict;
use Test::More tests => 30;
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
zop insert zkey1 -inf 9
member  3
zop insert zkey1 1e3 7
member4
zop insert zkey1 20 0

zop insert zkey1 10 7
member5
zop insert zkey1 5 3
a\0b
zop getbyscore zkey1 -inf..inf

zop insert zkey2 10 7
member1
set kvkey 0 0 6
datumx
zop insert kvkey 10 7
member1
zop insert zkey1 20 7
member1
zop insert zkey1 30 0

setattr zkey1 maxcount=7
zop insert zkey1 20 7
member9
setattr zkey1 maxcount=4000
zop insert zkey1 abc 6
member
zop insert zkey1 10abc 6
member
zop insert zkey1 nan 6
member
zop insert zkey1 0x10 6
member
zop insert zkey1 1e999 6
member
zop insert zkey1 10 0x0 6
member
zop insert zkey1 10 0x0202020202020202020202020202020202020202020202020202020202020202 6
member
zop insert zkey1 10 6 create 11 0 0 smallest_trim
member
zop insert zkey1 10 6 gt
member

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

# Success Cases
$cmd = "zop insert zkey1 10 7 create 11 0 0"; $val = "member1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 1.5 0x01 7"; $val = "member2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 -inf 9"; $val = "member  3"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 1e3 7"; $val = "member4"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 20 0\r\n"; $val = ""; $rst = "STORED"; # empty member
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 10 7"; $val = "member5"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 5 3"; $val = "a\0b"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop getbyscore zkey1 -inf..inf";
$rst = "VALUE 11 7\n-inf 9 member  3\n1.5 0x01 7 member2\n5 3 a\0b\n10 7 member1\n10 7 member5\n20 0 \n1000 7 member4\nEND";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop insert zkey2 10 7"; $val = "member1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert kvkey 10 7"; $val = "member1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 20 7"; $val = "member1"; $rst = "ELEMENT_EXISTS";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop insert zkey1 30 0\r\n"; $val = ""; $rst = "ELEMENT_EXISTS";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "setattr zkey1 maxcount=7"; $rst = "OK";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 20 7"; $val = "member9"; $rst = "OVERFLOWED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "setattr zkey1 maxcount=4000"; $rst = "OK";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 abc 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 10abc 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 nan 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 0x10 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 1e999 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 10 0x0 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 10 0x0202020202020202020202020202020202020202020202020202020202020202 6"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 10 6 create 11 0 0 smallest_trim"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop insert zkey1 10 6 gt"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=7\nEND";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
