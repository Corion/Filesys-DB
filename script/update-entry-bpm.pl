#!perl
use strict;
use 5.020;

#use Filter::signatures;
use feature 'signatures';
no warnings 'experimental::signatures';
use PerlX::Maybe;

use Filesys::DB;
use Filesys::DB::Watcher;
use Filesys::DB::Operation;

use Carp 'croak';
use Getopt::Long;
use POSIX 'strftime';
use Encode 'encode', 'decode';

use JSON::Path;
use YAML 'LoadFile';

use File::Basename;

use Filesys::DB::FTS::Tokenizer; # just to load it for our triggers

GetOptions(
    'mountpoint|m=s' => \my $mountpoint,
    'alias|a=s'      => \my $mount_alias,
    'config|c=s'     => \my $config_file,
    'dsn|d=s'        => \my $dsn,
    'dry-run|n'      => \my $dry_run,
    'limit=i'        => \my $limit,
);

$dsn //= 'dbi:SQLite:dbname=db/filesys-db.sqlite';

my $store = Filesys::DB->new(
   dbh => {
        dsn => $dsn,
   }
);
$store->init_config(
    default_config_file => 'filesys-db.yaml',
    config_file         => $config_file,
);

if( $mount_alias and $mountpoint ) {
    $store->mountpoints->{ $mount_alias } = +{ directory => $mountpoint, alias => $mount_alias };
}

my $sql_where = <<SQL;
         mime_type = 'audio/mpeg'
     and bpm is null
order by entry_id desc
SQL
if( $limit ) {
    $sql_where .= " limit $limit";
}

my @columns = ('mountpoint','filename');
my $sth = $store->entries( \@columns, $sql_where);

my @entries = map {
            $_->{filename} = $store->_inflate_filename($_->{mountpoint}, $_->{filename})->native;
            $_
    } $sth->fetchall_arrayref({})->@*;

my $jpath = JSON::Path->new( 'content.bpm' );
for my $file ( @entries ) {
    say $file->{filename};
    open my $dr, '-|', 'deeprhythm-bpm', '-q', $file->{filename}
        or die "Couldn't launch deeprhythm-bpm: $!";
    my $bpm = <$dr>;
    $bpm =~ s!\s+\z!!;
    if( $bpm =~ /^([\d.]+)$/ ) {
        $jpath->set( $file, $bpm );
        if( ! $dry_run ) {
            $store->insert_or_update_direntry( $file );
        }
    } else {
        say "Malformed BPM: '$bpm', skipping";
    }
    wait; # so we don't run out of PIDs
}
