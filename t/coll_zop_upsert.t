#!/usr/bin/perl

use strict;
use Test::More tests => 25;
use FindBin qw($Bin);
use lib "$Bin/lib";
use MemcachedTest;

=head
get kvkey
get zkey1
zop upsert zkey1 10 7 create 11 0 0
member1
zop upsert zkey1 20 7
member2
zop upsert zkey1 15 7 gt
member3
setattr zkey1 maxcount=3
zop upsert zkey1 30 0x01 7
member1
zop upsert zkey1 40 7 gt
member1
zop upsert zkey1 5 7 lt
member1
zop upsert zkey3 10 0x01 7 gt create 11 0 0
member1
getattr zkey1 count

zop upsert zkey2 10 7
member1
set kvkey 0 0 6
datumx
zop upsert kvkey 10 7
member1
zop upsert zkey1 50 7
member4
zop upsert zkey1 1 7 gt
member1
zop upsert zkey1 5 7 gt
member1
zop upsert zkey1 9 7 lt
member1
zop upsert zkey1 5 7 lt
member1
setattr zkey1 maxcount=4000
zop upsert zkey1 10 7 ge
member1
getattr zkey1 count

delete kvkey
delete zkey1
delete zkey3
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
$cmd = "zop upsert zkey1 10 7 create 11 0 0"; $val = "member1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 20 7"; $val = "member2"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 15 7 gt"; $val = "member3"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "setattr zkey1 maxcount=3"; $rst = "OK";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop upsert zkey1 30 0x01 7"; $val = "member1"; $rst = "REPLACED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 40 7 gt"; $val = "member1"; $rst = "REPLACED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 5 7 lt"; $val = "member1"; $rst = "REPLACED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey3 10 0x01 7 gt create 11 0 0"; $val = "member1"; $rst = "CREATED_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=3\nEND";
mem_cmd_is($sock, $cmd, "", $rst);

# Fail Cases
$cmd = "zop upsert zkey2 10 7"; $val = "member1"; $rst = "NOT_FOUND";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "set kvkey 0 0 6"; $val = "datumx"; $rst = "STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert kvkey 10 7"; $val = "member1"; $rst = "TYPE_MISMATCH";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 50 7"; $val = "member4"; $rst = "OVERFLOWED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 1 7 gt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 5 7 gt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 9 7 lt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "zop upsert zkey1 5 7 lt"; $val = "member1"; $rst = "NOT_STORED";
mem_cmd_is($sock, $cmd, $val, $rst);
$cmd = "setattr zkey1 maxcount=4000"; $rst = "OK";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "zop upsert zkey1 10 7 ge"; $rst = "CLIENT_ERROR bad command line format";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "getattr zkey1 count"; $rst = "ATTR count=3\nEND";
mem_cmd_is($sock, $cmd, "", $rst);

# Finalize
$cmd = "delete kvkey"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey1"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);
$cmd = "delete zkey3"; $rst = "DELETED";
mem_cmd_is($sock, $cmd, "", $rst);

# after test
release_memcached($engine, $server);
