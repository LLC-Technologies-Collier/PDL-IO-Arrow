package PDL::IO::Arrow;

use 5.010;
use strict;
use warnings;
use Carp qw(croak);
use Exporter 'import';
use PDL::Core;
use PDL::Types;
use PDL::Slices;
use PDL::Bad;
use XSLoader;

our $VERSION = '0.018';

XSLoader::load('PDL::IO::Arrow', $VERSION);

use constant {
    FORMAT_ARROW   => 0,
    FORMAT_PARQUET => 1,
};

our @EXPORT = qw(
    rarrow
    warrow
    rparquet
    wparquet
);

our @EXPORT_OK = qw(
    rarrow
    warrow
    rparquet
    wparquet
    rarrow_ipc_stream
    warrow_ipc_stream
    open_arrow_stream
    open_parquet_stream
    arrow2pdl_type
    pdl2arrow_type
);

my %ARROW_TO_PDL_TYPE = (
    float64 => 'double',
    double  => 'double',
    float32 => 'float',
    float   => 'float',
    int8    => 'sbyte',
    uint8   => 'byte',
    int16   => 'short',
    uint16  => 'ushort',
    int32   => 'long',
    uint32  => 'ulong',
    int64      => 'longlong',
    uint64     => 'ulonglong',
    bool       => 'byte',
    complex64  => 'cfloat',
    complex128 => 'cdouble',
);

my %PDL_TO_ARROW_TYPE = (
    double    => 'float64',
    float     => 'float32',
    sbyte     => 'int8',
    byte      => 'uint8',
    short     => 'int16',
    ushort    => 'uint16',
    long      => 'int32',
    ulong     => 'uint32',
    longlong  => 'int64',
    ulonglong => 'uint64',
    cfloat    => 'complex64',
    cdouble   => 'complex128',
);

my %PDL_ENUM = map { $_ => PDL::Type->new($_)->enum } keys %PDL_TO_ARROW_TYPE;

sub arrow2pdl_type {
    my ($arrow_type) = @_;
    return unless defined $arrow_type;
    return $ARROW_TO_PDL_TYPE{ lc($arrow_type) };
}

sub pdl2arrow_type {
    my ($pdl_type) = @_;
    return unless defined $pdl_type;
    my $name = ref($pdl_type) && $pdl_type->can('ioname') ? $pdl_type->ioname : $pdl_type;
    return $PDL_TO_ARROW_TYPE{ lc($name) };
}

sub _read_format {
    my ($source, $format, %opts) = @_;
    croak 'Source file path is required' unless defined $source;
    my %masks;
    my $cols = _xs_read_pdls($source, $format, \%PDL_ENUM, $opts{columns}, \%masks);
    my $fmt_name = ($format == FORMAT_PARQUET) ? 'parquet' : 'arrow';
    return _apply_masks_and_hdr($cols, \%masks, $fmt_name, $source);
}

sub _write_format {
    my ($columns, $dest, $format, %opts) = @_;
    croak 'Columns hashref is required' unless ref($columns) eq 'HASH';
    croak 'Destination path is required' unless defined $dest;

    my @names = sort keys %$columns;
    my (@vals, @masks);
    for my $name (@names) {
        my $v = $columns->{$name};
        if (ref($v) eq 'ARRAY') {
            push @vals,  $v;
            push @masks, undef;
        } else {
            my $flat = $v->flat;
            push @vals,  $flat;
            push @masks, ($flat->badflag ? $flat->isgood->byte : undef);
        }
    }
    _xs_write_pdls($dest, $format, \@names, \@vals, \@masks);
    return 1;
}

sub _apply_masks_and_hdr {
    my ($cols, $masks, $fmt_name, $source) = @_;
    return $cols unless ref($cols) eq 'HASH';
    for my $col (keys %$cols) {
        my $val = $cols->{$col};
        if (ref($val) && eval { $val->isa('PDL') }) {
            if (exists $masks->{$col}) {
                $val = $val->setbadif($masks->{$col} == 0);
                $cols->{$col} = $val;
            }
            $val->sethdr({
                name   => $col,
                format => $fmt_name,
                meta   => { source => $source },
            });
        }
    }
    return $cols;
}

sub open_arrow_stream {
    my ($source, %opts) = @_;
    croak 'Source file path is required' unless defined $source;
    my $batch_size = $opts{batch_size} // 65536;
    my $ptr = _xs_stream_open($source, FORMAT_ARROW, $opts{columns}, $batch_size);
    return bless {
        _ptr     => $ptr,
        source   => $source,
        format   => 'arrow',
    }, 'PDL::IO::Arrow::Stream';
}

sub open_parquet_stream {
    my ($source, %opts) = @_;
    croak 'Source file path is required' unless defined $source;
    my $batch_size = $opts{batch_size} // 65536;
    my $ptr = _xs_stream_open($source, FORMAT_PARQUET, $opts{columns}, $batch_size);
    return bless {
        _ptr     => $ptr,
        source   => $source,
        format   => 'parquet',
    }, 'PDL::IO::Arrow::Stream';
}


sub rarrow {
    my ($source, %opts) = @_;
    return _read_format($source, FORMAT_ARROW, %opts);
}

sub warrow {
    my ($columns, $dest, %opts) = @_;
    return _write_format($columns, $dest, FORMAT_ARROW, %opts);
}

sub rparquet {
    my ($source, %opts) = @_;
    return _read_format($source, FORMAT_PARQUET, %opts);
}

sub wparquet {
    my ($columns, $dest, %opts) = @_;
    return _write_format($columns, $dest, FORMAT_PARQUET, %opts);
}


sub rarrow_ipc_stream {
    my ($bytes) = @_;
    croak 'rarrow_ipc_stream requires a defined byte buffer' unless defined $bytes;
    my %masks;
    my $raw = _xs_read_ipc_stream_buffer($bytes, \%PDL_ENUM, \%masks);
    return _apply_masks_and_hdr($raw, \%masks, 'arrow_ipc_stream', '<memory>');
}

sub warrow_ipc_stream {
    my ($cols) = @_;
    croak 'warrow_ipc_stream requires a hashref of columns' unless ref($cols) eq 'HASH' && %{$cols};
    my @specs;
    for my $name (sort keys %{$cols}) {
        my $val = $cols->{$name};
        if (ref($val) eq 'ARRAY') {
            push @specs, {
                name         => $name,
                type         => 'utf8',
                num_elements => scalar(@{$val}),
                strings      => $val,
            };
        } elsif (ref($val) && eval { $val->isa('PDL') }) {
            my $tname = $val->type->ioname;
            croak "PDL_IND (indx) is rejected on Arrow write for column '$name'; cast to long or longlong"
                if $tname eq 'indx';
            my $flat = $val->flat->sever;
            my %spec = (
                name         => $name,
                type         => $tname,
                num_elements => $flat->nelem,
                data         => ${ $flat->get_dataref },
            );
            if ($flat->badflag) {
                my $valid = $flat->isgood->byte->sever;
                $spec{valid_bitmap} = ${ $valid->get_dataref };
            }
            push @specs, \%spec;
        } else {
            croak "Unsupported column value for '$name' in warrow_ipc_stream";
        }
    }
    return _xs_write_ipc_stream_buffer(\@specs);
}

package PDL::IO::Arrow::Stream;

use strict;
use warnings;

sub next_batch {
    my ($self) = @_;
    return unless $self->{_ptr};
    my %masks;
    my $batch = PDL::IO::Arrow::_xs_stream_next($self->{_ptr}, \%PDL_ENUM, \%masks);
    return unless defined $batch;
    return PDL::IO::Arrow::_apply_masks_and_hdr($batch, \%masks, $self->{format}, $self->{source});
}

sub export_c_stream {
    my ($self) = @_;
    return PDL::IO::Arrow::_xs_stream_export_c_stream($self->{_ptr});
}

sub free_c_stream {
    my ($class, $c_ptr) = @_;
    PDL::IO::Arrow::_xs_c_stream_free($c_ptr) if $c_ptr;
    return 1;
}

sub close {
    my ($self) = @_;
    if ($self->{_ptr}) {
        PDL::IO::Arrow::_xs_stream_close($self->{_ptr});
        $self->{_ptr} = 0;
    }
    return 1;
}

sub DESTROY {
    my ($self) = @_;
    $self->close;
}

sub CLONE_SKIP { 1 }

1;

__END__

=encoding UTF-8

=head1 NAME

PDL::IO::Arrow - Read and write PDL ndarrays via Apache Arrow and Parquet

=head1 VERSION

Version 0.018

=head1 SYNOPSIS

    use PDL;
    use PDL::IO::Arrow qw(rarrow warrow rparquet wparquet);

    # Read Arrow IPC or Parquet columnar data into PDL ndarrays
    my $cols = rparquet('events.parquet');
    my $scores = $cols->{score};

    # Write named PDL columns to Parquet or Arrow IPC
    wparquet({ id => long([1, 2, 3]), val => double([0.5, 1.5, 2.5]) }, 'out.parquet');
    warrow({ id => long([1, 2, 3]), val => double([0.5, 1.5, 2.5]) }, 'out.arrow');

=head1 DESCRIPTION

C<PDL::IO::Arrow> provides a unified L<PDL::IO> interface to Apache Arrow IPC
and Apache Parquet columnar datasets backed by Apache Arrow C++
(C<libarrow> and C<libparquet>). It is designed for columnar data interchange
between L<PDL> (and L<Data::Frame>) and external analytics engines such as
Apache Spark (Spark Connect), BigQuery Storage Read API, DuckDB, and RAPIDS
cuDF.

=head1 FUNCTIONS

=head2 rarrow

=for ref

Read an Apache Arrow IPC file into a hashref of named PDL ndarrays.

=for usage

  $cols = rarrow($filename);
  $cols = rarrow($filename, columns => ['id', 'score']);

=for example

  my $cols = rarrow('events.arrow');
  my $scores = $cols->{score};

Returns a hashref of columns by name. Numeric, boolean, and complex columns
are 1-D ndarrays, with nulls as bad values. String columns are arrayrefs, with
nulls as C<undef>. C<columns> limits the read to the named columns; the default
is all of them.

Each ndarray's header has the keys C<name>, C<format> (C<arrow>), and C<meta>,
which holds the file name as C<source>.

This reads the IPC file format. For the stream format, see
L</rarrow_ipc_stream>. Dies if the file cannot be read, if a named column does
not exist, if a complex column holds nulls, or if a column has another type,
such as a timestamp or a decimal.

=head2 warrow

=for ref

Write a hashref of named ndarrays or string arrayrefs to an Arrow IPC file.

=for usage

  warrow(\%columns, $filename);

=for example

  warrow({ id => long([1, 2, 3]), val => double([0.5, 1.5, 2.5]) }, 'out.arrow');

Writes the columns in name order and returns 1. An arrayref becomes a UTF-8
string column, with C<undef> as null. An ndarray is flattened to one dimension,
and its bad values become nulls. Bad values in complex ndarrays are not marked
as null.

All columns must have the same number of elements; this function does not check
that. Dies if there are no columns, if an ndarray has the type C<indx>, or if
the file cannot be written.

=head2 rparquet

=for ref

Read an Apache Parquet file into a hashref of named PDL ndarrays.

=for usage

  $cols = rparquet($filename);
  $cols = rparquet($filename, columns => ['id', 'score']);

=for example

  my $cols = rparquet('events.parquet');
  my $scores = $cols->{score};

The option, the return value, and the errors are the same as for L</rarrow>,
except that C<format> in the headers is C<parquet>.

=head2 wparquet

=for ref

Write a hashref of named ndarrays or string arrayrefs to a Parquet file.

=for usage

  wparquet(\%columns, $filename);

=for example

  wparquet({ id => long([1, 2, 3]), label => ['a', undef, 'c'] }, 'out.parquet');

Columns are handled as in L</warrow>. Row groups have at most 65536 rows.
Returns 1.

=head2 rarrow_ipc_stream

=for ref

Read Arrow IPC stream bytes from memory into a hashref of named ndarrays.

=for usage

  $cols = rarrow_ipc_stream($bytes);

C<$bytes> holds a complete stream, with its schema, as made by
L</warrow_ipc_stream>. All record batches are joined. Returns the same kind of
hashref as L</rarrow>. In the headers, C<format> is C<arrow_ipc_stream> and
C<source> is C<< <memory> >>. Dies if C<$bytes> is undefined or is not a valid
stream.

=head2 warrow_ipc_stream

=for ref

Turn a hashref of named ndarrays or string arrayrefs into Arrow IPC stream
bytes.

=for usage

  $bytes = warrow_ipc_stream(\%columns);

Returns a byte string. Columns are handled as in L</warrow>, but complex
ndarrays are not supported. Dies if C<%columns> is empty, or if a column is an
C<indx> or complex ndarray or is neither an ndarray nor an arrayref.

=head2 open_arrow_stream

=for ref

Open an Arrow IPC file for reading in batches.

=for usage

  my $st = open_arrow_stream($filename);
  my $st = open_arrow_stream($filename,
      columns => ['id', 'text'], batch_size => 8192);

Returns a C<PDL::IO::Arrow::Stream> object; see L</METHODS>. C<columns> limits
the read to the named columns. C<batch_size> is the largest number of rows in a
batch, 65536 by default. Batches do not cross the record batches of the file,
so a batch can be smaller. Dies if the file cannot be opened or a named column
does not exist.

=head2 open_parquet_stream

=for ref

Open a Parquet file for reading in batches.

=for usage

  my $st = open_parquet_stream($filename,
      columns => ['id', 'text'], batch_size => 8192);
  while (my $batch = $st->next_batch) {
      print $batch->{id}->nelem, "\n";
  }
  $st->close;

Takes the same options as L</open_arrow_stream> and returns the same kind of
object.

=head2 arrow2pdl_type

=for ref

Map an Apache Arrow type name to the corresponding PDL type name.

=for usage

  $pdl_type = arrow2pdl_type($arrow_type);

Maps an Apache Arrow primitive or complex type name (e.g. C<float64>,
C<float32>, C<int32>, C<int64>, C<uint8>, C<bool>, C<complex64>,
C<complex128>) to the corresponding L<PDL::Type> name. Case does not matter.
Returns a string, or C<undef> for a type that is not in L</TYPE MAPPING>.

=head2 pdl2arrow_type

=for ref

Map a PDL type name or L<PDL::Type> object to an Apache Arrow type name.

=for usage

  $arrow_type = pdl2arrow_type($pdl_type);

Maps a L<PDL::Type> object or type name to the corresponding Apache Arrow
type name. Returns C<undef> for other types, such as C<indx>. The names for
C<cfloat> and C<cdouble> are C<complex64> and C<complex128>, although files
store them as lists of two numbers.

=head1 METHODS

These are methods of the C<PDL::IO::Arrow::Stream> objects returned by
L</open_arrow_stream> and L</open_parquet_stream>.

=head2 next_batch

=for ref

Read the next batch of rows from a stream.

=for usage

  while (my $batch = $st->next_batch) { ... }

Returns a hashref of columns like that of L</rarrow>, or nothing at the end of
the file or after L</close>. Dies on a read error or an unsupported column
type.

=head2 export_c_stream

=for ref

Export a stream through the Arrow C stream interface.

=for usage

  my $ptr = $st->export_c_stream;

Returns the address of a new C<ArrowArrayStream> struct as an integer, to pass
to another library. The exported stream stays valid after L</close>. It shares
its position with the object: a batch read through one is not seen by the
other. Release it with L</free_c_stream>. Dies if the stream is closed.

=head2 free_c_stream

=for ref

Release a stream made by C<export_c_stream> and free its struct.

=for usage

  PDL::IO::Arrow::Stream->free_c_stream($ptr);

Call it once for each pointer. A false C<$ptr> is ignored. Returns 1.

=head2 close

=for ref

Close a stream.

=for usage

  $st->close;

Returns 1. Closing twice is harmless. A stream also closes when the object is
destroyed.

=head1 TYPE MAPPING

=over 4

=item * C<float64> E<lt>=E<gt> C<double>

=item * C<float32> E<lt>=E<gt> C<float>

=item * C<int8> E<lt>=E<gt> C<sbyte>

=item * C<uint8> / C<bool> E<lt>=E<gt> C<byte>

=item * C<int16> E<lt>=E<gt> C<short>

=item * C<uint16> E<lt>=E<gt> C<ushort>

=item * C<int32> E<lt>=E<gt> C<long>

=item * C<uint32> E<lt>=E<gt> C<ulong>

=item * C<int64> E<lt>=E<gt> C<longlong>

=item * C<uint64> E<lt>=E<gt> C<ulonglong>

=back

=head1 SEE ALSO

L<PDL>, L<PDL::IO::Protobuf>, L<Data::Frame>, L<Protobuf>

=head1 TUTORIAL

This tutorial translates the Apache Arrow C++/Python columnar table and
Parquet/IPC round-trip quickstart into Perl and L<PDL>.

=head2 1. Build a Columnar Table from PDL Ndarrays

In C<PDL::IO::Arrow>, a columnar table is represented as a Perl hashref mapping
column names to 1-D L<PDL> ndarrays of equal length:

    use strict;
    use warnings;
    use File::Temp qw(tempfile);
    use PDL;
    use PDL::IO::Arrow qw(
        rarrow warrow rparquet wparquet
        arrow2pdl_type pdl2arrow_type
    );

    my $table = {
        event_id => long([101, 102, 103, 104]),
        latency  => double([12.4, 8.1, 25.6, 15.0]),
        score    => float([0.92, 0.85, 0.40, 0.97]),
    };

=head2 2. Write and Read Apache Parquet

Write the columnar table to a Parquet file with L</wparquet> and read it back
with L</rparquet>:

    my ($pfh, $parquet_path) = tempfile(SUFFIX => '.parquet', UNLINK => 1);
    close $pfh;

    wparquet($table, $parquet_path);
    my $pq_cols = rparquet($parquet_path);

    printf "Parquet mean latency: %.2f ms\n", $pq_cols->{latency}->avg;

=head2 3. Write and Read Apache Arrow IPC

The same hashref can be serialized to Apache Arrow IPC (Feather v2) for
zero-copy interchange with Spark, DuckDB, or Polars:

    my ($afh, $arrow_path) = tempfile(SUFFIX => '.arrow', UNLINK => 1);
    close $afh;

    warrow($table, $arrow_path);
    my $ipc_cols = rarrow($arrow_path);

=head2 4. Inspect Type Mappings and Filter with PDL

Use L</pdl2arrow_type> and L</arrow2pdl_type> to inspect schema mappings, and
standard PDL indexing to filter rows:

    for my $col (sort keys %{$ipc_cols}) {
        my $pdl_t   = $ipc_cols->{$col}->type->ioname;
        my $arrow_t = pdl2arrow_type($pdl_t);
        printf "Column %-10s PDL=%-8s Arrow=%s\n", $col, $pdl_t, $arrow_t;
    }

    my $high_score = which($ipc_cols->{score} > 0.90);
    print 'High-score event IDs: ', $ipc_cols->{event_id}->index($high_score), "\n";

See C<examples/quickstart.pl> in the distribution for a complete runnable
script.

=head1 TYPES

Supports real numeric PDL types (C<byte>, C<sbyte>, C<short>, C<ushort>,
C<long>, C<ulong>, C<longlong>, C<ulonglong>, C<float>, C<double>) as well as
native complex types (C<cfloat> / C<complex64> and C<cdouble> / C<complex128>)
stored as Arrow fixed-size lists of two numbers. Variable-size lists in which
every element has two numbers are read as complex too.

=head1 AUTHOR

C.J. Collier E<lt>cjac@google.comE<gt>

=head1 COPYRIGHT AND LICENSE

Copyright 2026 Google LLC

This library is free software; you can redistribute it and/or modify it under
the same terms as Perl itself.

=cut
