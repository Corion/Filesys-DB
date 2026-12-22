#!perl
use 5.020;
use Filesys::DB;
use DBIx::RunSQL;
use Getopt::Long;
use YAML 'LoadFile';
use PerlX::Maybe;
use Text::Table;

our $order_by='';
our $direction='';
our $output_format;
GetOptions(
    'mountpoint|m=s' => \my $mountpoint,
    'alias|a=s' => \my $mount_alias,
    'config|f=s' => \my $config_file,
    'columns|c=s' => \my @columns,
    'limit=n'         => \my $limit,
    'output-format=s' => \$output_format,

    # ls options
    't' => sub { $order_by = 'mtime' },
    'r' => sub { $direction = 'desc' },
    'print0' => sub { $\ = "\0"; $output_format = 'plain' },
);

$order_by //= 'entry_id';

if( ! -t STDOUT) {
    $output_format //= 'plain';
    @columns = ('mountpoint','filename') unless @columns;
}

$output_format //= 'table';

@columns = ('mountpoint', 'filename') unless @columns;
my $sql = join " ", @ARGV;

if( $order_by ) {
    $sql .= " order by $order_by $direction";
}

if( $limit ) {
    $sql .= " limit $limit";
}

my $config = {};
my $user_config = {};
if(! defined $config_file ) {
    if ( -f 'filesys-db.yaml' ) {
        $config_file = 'filesys-db.yaml';
    } else {
        $user_config = {
            mountpoints => [
                {
                  alias => $mount_alias // '${MOUNT}',
                  directory => $mountpoint //  $ARGV[0],
                }
            ],
        }
    }
}
if( $config_file ) {
    $user_config = LoadFile( $config_file );
};
$user_config->{mountpoints} //= {};
$config->{mountpoints} = $user_config->{mountpoints};

@columns = map { split /\,/ } @columns;

my $store = Filesys::DB->new(
    mountpoints => {
        %{ $config->{mountpoints} },
        maybe $mount_alias => $mountpoint,
    },
);

if( $output_format eq 'table' ) {
    # Hrr - we want the inflated filenames, but still want to keep the DBI
    # column metadata here...
    my $sth = $store->entries( \@columns, $sql);
    my @header = $sth->{NAME}->@*;
    my $table = Text::Table->new( @header );
    my @entries =
        map {
            $_->{filename} = $store->_inflate_filename($_->{mountpoint}, $_->{filename})->native;
            [ @{ $_ }{ @header } ]
        } $sth->fetchall_arrayref({})->@*;
    $table->load( @entries );
    print $table;
} else {
    use File::Basename;
    print dirname($_),"\0"
        for map { $store->_inflate_filename($_->{mountpoint}, $_->{filename}) }
            @{ $store->entries( \@columns, $sql)->fetchall_arrayref({}) };
}
