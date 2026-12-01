"""Ontology mappings for ENCODE metadata transformation to C2M2 format."""

# Prefix marking a CV term minted here rather than drawn from EDAM. EDAM has
# no term for every format ENCODE publishes, and the alternative -- aliasing
# an unrepresented format onto the nearest EDAM term -- is what produced the
# starch/BED conflation (#69, #72): the format becomes indistinguishable from
# the one it was aliased to, and the processor that claims that EDAM term
# picks it up and mangles it. A minted token says "no standard term exists"
# without lying about what the file is.
MINTED_FORMAT_PREFIX = "cfdb:"

# ENCODE file_format to EDAM format CV terms
# Reference: https://edamontology.org/page/formats
FILE_FORMAT_TO_EDAM = {
    # Sequence formats
    "fastq": {"id": "format:1930", "name": "FASTQ"},
    "fasta": {"id": "format:1929", "name": "FASTA"},
    # Alignment formats
    "bam": {"id": "format:2572", "name": "BAM"},
    "sam": {"id": "format:2573", "name": "SAM"},
    "cram": {"id": "format:3462", "name": "CRAM"},
    # Genomic interval formats
    "bed": {"id": "format:3003", "name": "BED"},
    # Deliberately NOT format:3003/BED. BEDPE columns are chrom1/start1/end1/
    # chrom2/start2/end2, so the BED tabix pipeline would sort and index the
    # first mate and leave the second unindexed -- a cached artifact that
    # looks successful and is wrong. EDAM has no BEDPE term (OLS4:
    # q=bedpe&ontology=edam returns nothing), so the token is minted. The
    # distinct *name* is what matters operationally: processor lookup keys on
    # ``file_format.name`` (``processors.tools.format_name``), and "bedpe" is
    # in no processor's ``supported_formats``, so /data streams the raw
    # upstream file instead of a mangled index until a real processor exists.
    "bedpe": {"id": f"{MINTED_FORMAT_PREFIX}bedpe", "name": "bedpe"},
    "broadpeak": {"id": "format:3614", "name": "BroadPeak"},
    "narrowpeak": {"id": "format:3613", "name": "NarrowPeak"},
    "gappedpeak": {"id": "format:3003", "name": "BED"},  # gappedPeak is BED variant
    "bed narrowpeak": {"id": "format:3613", "name": "NarrowPeak"},
    "bed broadpeak": {"id": "format:3614", "name": "BroadPeak"},
    # Variant formats
    "vcf": {"id": "format:3016", "name": "VCF"},
    # Annotation formats
    "gtf": {"id": "format:2306", "name": "GTF"},
    "gff": {"id": "format:1975", "name": "GFF"},
    "gff3": {"id": "format:1975", "name": "GFF3"},
    # Signal/coverage formats
    "bigwig": {"id": "format:3006", "name": "bigWig"},
    "bigbed": {"id": "format:3004", "name": "bigBed"},
    "wig": {"id": "format:3005", "name": "WIG"},
    "bedgraph": {"id": "format:3583", "name": "bedGraph"},
    # Tabular formats
    "tsv": {"id": "format:3475", "name": "TSV"},
    "csv": {"id": "format:3752", "name": "CSV"},
    # Archive/compressed formats
    "tar": {"id": "format:3981", "name": "TAR"},
    "hdf5": {"id": "format:3590", "name": "HDF5"},
    # Other formats
    "json": {"id": "format:3464", "name": "JSON"},
    "txt": {"id": "format:2330", "name": "Plain text"},
    "pdf": {"id": "format:3508", "name": "PDF"},
    "png": {"id": "format:3603", "name": "PNG"},
    "jpg": {"id": "format:3579", "name": "JPG"},
    "jpeg": {"id": "format:3579", "name": "JPG"},
    # Microscopy images. "ome.tif" is a compound key: OME-TIFF is a TIFF
    # carrying OME-XML metadata, and EDAM names it separately (format:3727).
    "tif": {"id": "format:3591", "name": "TIFF"},
    "tiff": {"id": "format:3591", "name": "TIFF"},
    "ome.tif": {"id": "format:3727", "name": "OME-TIFF"},
    "ome.tiff": {"id": "format:3727", "name": "OME-TIFF"},
    "hic": {"id": "format:3590", "name": "HDF5"},  # .hic files are HDF5-based
    "pairs": {"id": "format:2330", "name": "Plain text"},  # 4DN pairs format
    "cool": {"id": "format:3590", "name": "HDF5"},  # cooler format is HDF5-based
    "mcool": {"id": "format:3590", "name": "HDF5"},  # multi-resolution cooler
    "idat": {"id": "format:2333", "name": "Binary format"},
    "cel": {"id": "format:1638", "name": "CEL"},
    "rcc": {"id": "format:2330", "name": "Plain text"},
    "sra": {"id": "format:3698", "name": "SRA format"},
    "database": {"id": "format:2330", "name": "Plain text"},
    "starch": {"id": "format:3003", "name": "BED"},  # BEDOPS compressed BED archive
    "tagalign": {"id": "format:3003", "name": "BED"},  # tagAlign is a BED variant
    # Structurally a bigBed, but its trailing columns encode an interaction's
    # source and target endpoints. Extracting it with bigBedToBed and indexing
    # the leading three columns is range-coherent but silently degrades the
    # interaction to an interval, so it is kept distinct for the same reason
    # as "bedpe" above. EDAM has no bigInteract term either.
    #
    # Unlike bedpe, this trades a working capability for an honest one:
    # the old index answered range queries correctly, so /index on these
    # files goes from degraded-but-usable to 404 until the tileset
    # endpoints land. That reaches bigInteract already in the experiment
    # corpus, not only newly ingested annotation files.
    "biginteract": {"id": f"{MINTED_FORMAT_PREFIX}biginteract", "name": "bigInteract"},
    "csfasta": {"id": "format:1929", "name": "FASTA"},  # color-space FASTA (SOLiD)
    "csqual": {"id": "format:2330", "name": "Plain text"},  # color-space quality scores
    "h5ad": {"id": "format:3590", "name": "HDF5"},  # AnnData HDF5 format
    "h5mu": {"id": "format:3590", "name": "HDF5"},  # MuData HDF5 format
    "h5": {"id": "format:3590", "name": "HDF5"},
    "snap": {"id": "format:3590", "name": "HDF5"},  # SnapATAC cell matrix, HDF5-based
    "mtx": {"id": "format:3916", "name": "MTX"},  # Matrix Market exchange
    "sf": {"id": "format:3475", "name": "TSV"},  # salmon quant.sf, tab-separated
    # EDAM has neither an Arrow nor a Parquet term (OLS4 returns nothing for
    # either), and aliasing columnar binaries onto a text or HDF5 term would
    # misdescribe them to every consumer that trusts the id, so the tokens
    # are minted — same reasoning as "bedpe" above.
    "arrow": {"id": f"{MINTED_FORMAT_PREFIX}arrow", "name": "Arrow"},
    "parquet": {"id": f"{MINTED_FORMAT_PREFIX}parquet", "name": "Parquet"},
    # Vendor whole-slide and microscope formats. EDAM has a term for none of
    # them (OLS4 returns nothing for CZI, SVS, NDPI, SCN, VSI, ETS or
    # QPTIFF). Several are TIFF containers underneath, but a client choosing
    # a reader needs the vendor layout, so they are minted rather than
    # aliased onto TIFF.
    "qptiff": {"id": f"{MINTED_FORMAT_PREFIX}qptiff", "name": "QPTIFF"},
    "svs": {"id": f"{MINTED_FORMAT_PREFIX}svs", "name": "Aperio SVS"},
    "ndpi": {"id": f"{MINTED_FORMAT_PREFIX}ndpi", "name": "Hamamatsu NDPI"},
    "scn": {"id": f"{MINTED_FORMAT_PREFIX}scn", "name": "Leica SCN"},
    "czi": {"id": f"{MINTED_FORMAT_PREFIX}czi", "name": "Zeiss CZI"},
    "vsi": {"id": f"{MINTED_FORMAT_PREFIX}vsi", "name": "Olympus VSI"},
    "ets": {"id": f"{MINTED_FORMAT_PREFIX}ets", "name": "Olympus ETS"},
}

# ENCODE output_type to EDAM data CV terms
# Reference: https://edamontology.org/page/data
OUTPUT_TYPE_TO_EDAM = {
    # Raw sequence data
    "reads": {"id": "data:0924", "name": "Sequence trace"},
    "raw reads": {"id": "data:0924", "name": "Sequence trace"},
    # Alignments
    "alignments": {"id": "data:0863", "name": "Sequence alignment"},
    "unfiltered alignments": {"id": "data:0863", "name": "Sequence alignment"},
    "redacted alignments": {"id": "data:0863", "name": "Sequence alignment"},
    "transcriptome alignments": {"id": "data:0863", "name": "Sequence alignment"},
    # Peaks/regions
    "peaks": {"id": "data:3002", "name": "Annotation track"},
    "replicated peaks": {"id": "data:3002", "name": "Annotation track"},
    "stable peaks": {"id": "data:3002", "name": "Annotation track"},
    "conservative IDR thresholded peaks": {"id": "data:3002", "name": "Annotation track"},
    "optimal IDR thresholded peaks": {"id": "data:3002", "name": "Annotation track"},
    "pseudoreplicated IDR thresholded peaks": {"id": "data:3002", "name": "Annotation track"},
    "IDR ranked peaks": {"id": "data:3002", "name": "Annotation track"},
    "hotspots": {"id": "data:3002", "name": "Annotation track"},
    # Signal tracks
    "signal": {"id": "data:2884", "name": "Plot"},
    "signal p-value": {"id": "data:2884", "name": "Plot"},
    "signal of unique reads": {"id": "data:2884", "name": "Plot"},
    "signal of all reads": {"id": "data:2884", "name": "Plot"},
    "fold change over control": {"id": "data:2884", "name": "Plot"},
    "plus strand signal of unique reads": {"id": "data:2884", "name": "Plot"},
    "minus strand signal of unique reads": {"id": "data:2884", "name": "Plot"},
    "plus strand signal of all reads": {"id": "data:2884", "name": "Plot"},
    "minus strand signal of all reads": {"id": "data:2884", "name": "Plot"},
    "read-depth normalized signal": {"id": "data:2884", "name": "Plot"},
    "control normalized signal": {"id": "data:2884", "name": "Plot"},
    "percentage normalized signal": {"id": "data:2884", "name": "Plot"},
    # Gene expression
    "gene quantifications": {"id": "data:2603", "name": "Expression data"},
    "transcript quantifications": {"id": "data:2603", "name": "Expression data"},
    "exon quantifications": {"id": "data:2603", "name": "Expression data"},
    "microRNA quantifications": {"id": "data:2603", "name": "Expression data"},
    "splice junctions": {"id": "data:2603", "name": "Expression data"},
    # Methylation
    "methylation state at CpG": {"id": "data:1772", "name": "Methylation data"},
    "methylation state at CHG": {"id": "data:1772", "name": "Methylation data"},
    "methylation state at CHH": {"id": "data:1772", "name": "Methylation data"},
    # Variants
    "variant calls": {"id": "data:3498", "name": "Sequence variations"},
    # Chromatin structure
    "chromatin interactions": {"id": "data:0006", "name": "Data"},
    "contact matrix": {"id": "data:2082", "name": "Matrix"},
    "contact domains": {"id": "data:3002", "name": "Annotation track"},
    "loops": {"id": "data:3002", "name": "Annotation track"},
    "topologically associated domains": {"id": "data:3002", "name": "Annotation track"},
    # Annotations
    "genome annotations": {"id": "data:1255", "name": "Sequence features"},
    "element annotations": {"id": "data:1255", "name": "Sequence features"},
    "transcription start sites": {"id": "data:1255", "name": "Sequence features"},
    "enhancer predictions": {"id": "data:1255", "name": "Sequence features"},
    "long range chromatin interactions": {"id": "data:0006", "name": "Data"},
    # Annotation datasets (type=Annotation ingest)
    #
    # Verified against the live annotation TSVs: these five values are the
    # complete Output type domain of the two ingested annotation_types, and
    # none of them appeared above, so without these entries every annotation
    # file would carry data_type=None.
    #
    # The element/gene link types resolve to the generic "data:0006" rather
    # than to a features or track term. EDAM has nothing for a predicted
    # regulatory relationship between two loci, and the pre-existing
    # "chromatin interactions" entry already made that call the same way. A
    # deliberately vague term is preferable to claiming these files are
    # something they are not.
    "candidate Cis-Regulatory Elements": {"id": "data:1255", "name": "Sequence features"},
    "elements reference": {"id": "data:1255", "name": "Sequence features"},
    "element gene links": {"id": "data:0006", "name": "Data"},
    "thresholded element gene links": {"id": "data:0006", "name": "Data"},
    "thresholded links": {"id": "data:0006", "name": "Data"},
    # Reference data
    "genome reference": {"id": "data:2340", "name": "Genome identifier"},
    "sequence alignability": {"id": "data:0006", "name": "Data"},
    "blacklisted regions": {"id": "data:3002", "name": "Annotation track"},
    # QC/metrics
    "enrichment": {"id": "data:2048", "name": "Report"},
    "FRiP": {"id": "data:2048", "name": "Report"},
    "mapping quality thresholded": {"id": "data:0006", "name": "Data"},
    # Other
    "reporter code counts": {"id": "data:0006", "name": "Data"},
    "index": {"id": "data:0006", "name": "Data"},
    "genome index": {"id": "data:0006", "name": "Data"},
}

# ENCODE assay_title to OBI assay type CV terms
# Reference: http://purl.obolibrary.org/obo/obi
ASSAY_TITLE_TO_OBI = {
    # Chromatin accessibility
    "ATAC-seq": {"id": "OBI:0002039", "name": "ATAC-seq"},
    "DNase-seq": {"id": "OBI:0001853", "name": "DNase-seq"},
    "FAIRE-seq": {"id": "OBI:0001859", "name": "FAIRE-seq"},
    "MNase-seq": {"id": "OBI:0001924", "name": "MNase-seq"},
    # Histone modification
    "ChIP-seq": {"id": "OBI:0000716", "name": "ChIP-seq"},
    "Histone ChIP-seq": {"id": "OBI:0000716", "name": "ChIP-seq"},
    "Mint-ChIP-seq": {"id": "OBI:0000716", "name": "ChIP-seq"},
    "Control ChIP-seq": {"id": "OBI:0000716", "name": "ChIP-seq"},
    "TF ChIP-seq": {"id": "OBI:0000716", "name": "ChIP-seq"},
    # Transcription
    "RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "total RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "polyA plus RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "polyA minus RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "small RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "long read RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "microRNA-seq": {"id": "OBI:0001922", "name": "miRNA profiling by high throughput sequencing"},
    "miRNA-seq": {"id": "OBI:0001922", "name": "miRNA profiling by high throughput sequencing"},
    "shRNA knockdown followed by RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "siRNA knockdown followed by RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "CRISPR RNA-seq": {"id": "OBI:0001271", "name": "RNA-seq"},
    "single-cell RNA sequencing assay": {"id": "OBI:0002631", "name": "single-cell RNA-seq"},
    "scRNA-seq": {"id": "OBI:0002631", "name": "single-cell RNA-seq"},
    # Nascent transcription
    "GRO-seq": {"id": "OBI:0001677", "name": "GRO-seq"},
    "GRO-cap": {"id": "OBI:0001677", "name": "GRO-seq"},
    "PRO-seq": {"id": "OBI:0002084", "name": "PRO-seq"},
    "PRO-cap": {"id": "OBI:0002084", "name": "PRO-seq"},
    "CAGE": {"id": "OBI:0001674", "name": "CAGE"},
    "RAMPAGE": {"id": "OBI:0001864", "name": "RAMPAGE"},
    "MPRA": {"id": "OBI:0002675", "name": "MPRA"},
    "STARR-seq": {"id": "OBI:0002041", "name": "STARR-seq"},
    # DNA methylation
    "WGBS": {"id": "OBI:0001863", "name": "whole genome bisulfite sequencing"},
    "whole-genome shotgun bisulfite sequencing": {"id": "OBI:0001863", "name": "whole genome bisulfite sequencing"},
    "RRBS": {"id": "OBI:0001862", "name": "reduced representation bisulfite sequencing"},
    "MeDIP-seq": {"id": "OBI:0001861", "name": "MeDIP-seq"},
    "TAB-seq": {"id": "OBI:0002086", "name": "TAB-seq"},
    # Chromatin conformation
    "Hi-C": {"id": "OBI:0002042", "name": "Hi-C"},
    "in situ Hi-C": {"id": "OBI:0002042", "name": "Hi-C"},
    "intact Hi-C": {"id": "OBI:0002042", "name": "Hi-C"},
    "Capture Hi-C": {"id": "OBI:0002457", "name": "capture Hi-C"},
    "Micro-C": {"id": "OBI:0003102", "name": "Micro-C"},
    "ChIA-PET": {"id": "OBI:0001848", "name": "ChIA-PET"},
    "PLAC-seq": {"id": "OBI:0002457", "name": "capture Hi-C"},  # Similar to capture Hi-C
    "5C": {"id": "OBI:0001916", "name": "5C"},
    # Protein-DNA binding
    "CUT&RUN": {"id": "OBI:0003003", "name": "CUT&RUN"},
    "CUT&Tag": {"id": "OBI:0003004", "name": "CUT&Tag"},
    # Replication timing
    "Repli-seq": {"id": "OBI:0001917", "name": "Repli-seq"},
    "Repli-chip": {"id": "OBI:0001916", "name": "Repli-chip"},
    # RNA binding
    "RIP-seq": {"id": "OBI:0001857", "name": "RIP-seq"},
    "CLIP-seq": {"id": "OBI:0001919", "name": "CLIP-seq"},
    "iCLIP": {"id": "OBI:0001919", "name": "CLIP-seq"},
    "eCLIP": {"id": "OBI:0002111", "name": "eCLIP"},
    # Single cell
    "single-nucleus ATAC-seq": {"id": "OBI:0002762", "name": "snATAC-seq"},
    "snATAC-seq": {"id": "OBI:0002762", "name": "snATAC-seq"},
    "scATAC-seq": {"id": "OBI:0002762", "name": "snATAC-seq"},
    "10x multiome": {"id": "OBI:0002764", "name": "10x multiome"},
    # Genetic screens
    "genetic modification followed by DNase-seq": {"id": "OBI:0001853", "name": "DNase-seq"},
    "pooled clone sequencing": {"id": "OBI:0001271", "name": "RNA-seq"},
    # Other
    "whole genome sequencing": {"id": "OBI:0002117", "name": "whole genome sequencing"},
    "WGS": {"id": "OBI:0002117", "name": "whole genome sequencing"},
    "Bru-seq": {"id": "OBI:0002083", "name": "Bru-seq"},
    "BruUV-seq": {"id": "OBI:0002083", "name": "Bru-seq"},
    "BruChase-seq": {"id": "OBI:0002083", "name": "Bru-seq"},
    "HiChIP": {"id": "OBI:0002914", "name": "HiChIP"},
}

# Organism name to NCBI Taxonomy mapping
# Reference: https://www.ncbi.nlm.nih.gov/taxonomy
ORGANISM_TO_NCBI_TAXONOMY = {
    "Homo sapiens": {"id": "NCBI:txid9606", "name": "Homo sapiens", "clade": "species"},
    "human": {"id": "NCBI:txid9606", "name": "Homo sapiens", "clade": "species"},
    "Mus musculus": {"id": "NCBI:txid10090", "name": "Mus musculus", "clade": "species"},
    "mouse": {"id": "NCBI:txid10090", "name": "Mus musculus", "clade": "species"},
    "Drosophila melanogaster": {"id": "NCBI:txid7227", "name": "Drosophila melanogaster", "clade": "species"},
    "Caenorhabditis elegans": {"id": "NCBI:txid6239", "name": "Caenorhabditis elegans", "clade": "species"},
}


# HuBMAP organ code (``organs[].code`` in the files index, UBKG's
# ``rui_code``) to its UBERON term, named by the UBERON label so an id
# carries the same name here as in ENCODE and 4DN. Snapshot of the UBKG
# organs endpoint (ontology.api.hubmapconsortium.org/organs?
# application_context=HUBMAP) taken 2026-11-20, labels from OLS4. UBKG's
# ``organ_uberon`` holds FMA ids for the lateral knee, mammary gland and
# tonsil codes; those map to their side-neutral UBERON parent, which UBKG
# names under ``category``. A static table rather than a per-sync fetch, as
# the loader's issue allows: a fetch that fails would strip anatomy from the
# whole slice, and UBKG's display terms ("Kidney (Left)") are not UBERON
# labels ("left kidney"). A code that appears upstream later is counted and
# logged as unmapped by the loader until it is added here.
HUBMAP_ORGAN_TO_UBERON = {
    "AD": {"id": "UBERON:0001013", "name": "adipose tissue"},
    "BD": {"id": "UBERON:0000178", "name": "blood"},
    "BL": {"id": "UBERON:0001255", "name": "urinary bladder"},
    "BM": {"id": "UBERON:0002371", "name": "bone marrow"},
    "BR": {"id": "UBERON:0000955", "name": "brain"},
    "BV": {"id": "UBERON:0004537", "name": "blood vasculature"},
    "HT": {"id": "UBERON:0000948", "name": "heart"},
    "ID": {"id": "UBERON:0001066", "name": "intervertebral disk"},
    "LA": {"id": "UBERON:0001737", "name": "larynx"},
    "LB": {"id": "UBERON:0002178", "name": "left main bronchus"},
    "LE": {"id": "UBERON:0004548", "name": "left eye"},
    "LF": {"id": "UBERON:0001303", "name": "left fallopian tube"},
    "LI": {"id": "UBERON:0000059", "name": "large intestine"},
    "LK": {"id": "UBERON:0004538", "name": "left kidney"},
    "LL": {"id": "UBERON:0002168", "name": "left lung"},
    "LN": {"id": "UBERON:0001465", "name": "knee"},  # Knee (Left): side-neutral parent; UBKG gives FMA here
    "LO": {"id": "UBERON:0002119", "name": "left ovary"},
    "LT": {"id": "UBERON:0002372", "name": "tonsil"},  # Tonsil (Left): side-neutral parent; UBKG gives FMA here
    "LU": {"id": "UBERON:0001223", "name": "left ureter"},
    "LV": {"id": "UBERON:0002107", "name": "liver"},
    "LY": {"id": "UBERON:0000029", "name": "lymph node"},
    "MB": {"id": "UBERON:0002205", "name": "manubrium of sternum"},  # Manubrium: UBKG gives UBERON:2001553, a teleost term
    "MH": {"id": "UBERON:0000165", "name": "mouth"},
    "ML": {"id": "UBERON:0001911", "name": "mammary gland"},  # Mammary Gland (Left): side-neutral parent; UBKG gives FMA here
    "MR": {"id": "UBERON:0001911", "name": "mammary gland"},  # Mammary Gland (Right): side-neutral parent; UBKG gives FMA here
    "PA": {"id": "UBERON:0001264", "name": "pancreas"},
    "PL": {"id": "UBERON:0001987", "name": "placenta"},
    "PR": {"id": "UBERON:0002367", "name": "prostate gland"},  # Prostate: UBKG gives UBERON:0000079, the whole male reproductive system
    "PV": {"id": "UBERON:0001270", "name": "bony pelvis"},
    "RB": {"id": "UBERON:0002177", "name": "right main bronchus"},
    "RE": {"id": "UBERON:0004549", "name": "right eye"},
    "RF": {"id": "UBERON:0001302", "name": "right fallopian tube"},
    "RK": {"id": "UBERON:0004539", "name": "right kidney"},
    "RL": {"id": "UBERON:0002167", "name": "right lung"},
    "RN": {"id": "UBERON:0001465", "name": "knee"},  # Knee (Right): side-neutral parent; UBKG gives FMA here
    "RO": {"id": "UBERON:0002118", "name": "right ovary"},
    "RT": {"id": "UBERON:0002372", "name": "tonsil"},  # Tonsil (Right): side-neutral parent; UBKG gives FMA here
    "RU": {"id": "UBERON:0001222", "name": "right ureter"},
    "SC": {"id": "UBERON:0002240", "name": "spinal cord"},
    "SI": {"id": "UBERON:0002108", "name": "small intestine"},
    "SK": {"id": "UBERON:0002097", "name": "skin of body"},
    "SP": {"id": "UBERON:0002106", "name": "spleen"},
    "ST": {"id": "UBERON:0000975", "name": "sternum"},
    "TH": {"id": "UBERON:0002370", "name": "thymus"},
    "TR": {"id": "UBERON:0003126", "name": "trachea"},
    "UT": {"id": "UBERON:0000995", "name": "uterus"},
    "VL": {"id": "UBERON:0004536", "name": "lymph vasculature"},
}


def get_file_format(encode_format: str) -> dict | None:
    """
    Map ENCODE file_format to EDAM CV term.

    Args:
        encode_format: ENCODE file format string

    Returns:
        Dict with EDAM id and name, or None if not mapped
    """
    if not encode_format or not encode_format.strip():
        return None
    key = encode_format.lower()
    result = FILE_FORMAT_TO_EDAM.get(key)
    if result:
        return result
    base = key.split()[0]
    return FILE_FORMAT_TO_EDAM.get(base)


def get_data_type(output_type: str) -> dict | None:
    """
    Map ENCODE output_type to EDAM data CV term.

    Args:
        output_type: ENCODE output_type string

    Returns:
        Dict with EDAM id and name, or None if not mapped
    """
    if not output_type:
        return None
    return OUTPUT_TYPE_TO_EDAM.get(output_type)


def get_assay_type(assay_title: str) -> dict | None:
    """
    Map ENCODE assay_title to OBI CV term.

    Args:
        assay_title: ENCODE assay_title string

    Returns:
        Dict with OBI id and name, or None if not mapped
    """
    if not assay_title:
        return None
    return ASSAY_TITLE_TO_OBI.get(assay_title)


def get_taxonomy(organism: str) -> dict | None:
    """
    Map organism name to NCBI Taxonomy term.

    Args:
        organism: Organism name (e.g., "Homo sapiens", "human")

    Returns:
        Dict with NCBI taxonomy id, name, and clade, or None if not mapped
    """
    if not organism:
        return None
    return ORGANISM_TO_NCBI_TAXONOMY.get(organism)
