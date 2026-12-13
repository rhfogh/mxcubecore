#  encoding: utf-8
"""Experiment report generator

License:

This file is part of MXCuBE.

MXCuBE is free software: you can redistribute it and/or modify
it under the terms of the GNU Lesser General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

MXCuBE is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU Lesser General Public License for more details.

You should have received a copy of the GNU Lesser General Public License
along with MXCuBE. If not, see <https://www.gnu.org/licenses/>.
"""
import hashlib
import json
import os
from pathlib import Path
import sys
from mxlims.impl.MxlimsImplementation import BaseMessage
from mxlims.core.MxlimsObject import MxlimsObject
from mxlims.mxpydantic.objects.MxExperiment import MxExperiment
from mxlims.mxpydantic.messages.MxlimsMessageStrict import MxlimsMessageStrict

from pyicat_plus.metadata.drac_report_builder import DracReportBuilder

# EDNA uses the ANGSTROM SIGN (U+212B), not LATIN CAPITAL LETTER A WITH RING ABOVE
ANGSTROM = "\u212b"
DIVIDER = 120 * "="
REPORT_DIR = "gphl_report"

DEFAULT_DATA_DIR = Path(
    "/home/rhfogh/Projects/MASSIFreport/input/drac_report_builder_example2/drac_report_builder/data"
)
GPHL_FILE = "gphl_report_data.json"

def make_report(input_file : Path, **options):

    # Init
    output_dir = options.get("output")
    output_dir = Path(output_dir) if output_dir else input_file.parent
    output_dir = output_dir / REPORT_DIR
    stratcal_data = None

    # Load message and get MxExperiment
    message = MxlimsMessageStrict.from_message_file()
    exps = list(
        exp for exp in message.mx_experiment.values() if exp.started_from is None
    )
    if len(exps) == 1:
        experiment = exps.values()[0]
    else:
        raise ValueError(
            f"Input file must contain a single top-level MxExperiment, was {len(exps)}"
        )

    # Add stratcal data from stratcal log file
    procdir = options.get("procdir")
    if procdir:
        ll1 = Path(procdir).glob("**/stratcal.stdout")
        if len(ll1) == 1:
            load_stratcal_data(experiment, ll1[0])

    # Build and export report
    report = build_report(experiment, procdir)
    os.makedirs(output_dir, exist_ok=True)
    path_to_json = report.render_json(output_dir)
    print ("JSON output:", path_to_json)
    path_to_html = report.render_html(output_dir, name_of_index_file="index.html")
    print ("HTML output:", path_to_html)
    return path_to_json, path_to_html

def build_report(experiment : MxExperiment, procdir : Path):
    report = DracReportBuilder(
        dataset_type="GPhL Worlflow Experiment",
        dataset_title="GPhL experiment summary",
    )
    report.add_info(" ")
    report.add_info(DIVIDER)
    report.add_info("Characterisation:")
    add_reference_images(report, data["images"], image_dir)
    add_image_quality_indicators(report)
    report.add_info(" ")
    report.add_info(DIVIDER)
    report.add_info("Indexing solution:")
    selected_solution = data.get("selected_solution")
    if selected_solution is None:
        report.add_warning(
            "WARNING, no indexing solution! Using fall-back Triclinic strategy"
        )
    else:
        add_indexing_table(report, data["indexing_solutions"])
        add_indexing_table(report, [data["indexing_solutions"][selected_solution]])
    report.add_info(" ")
    report.add_info(DIVIDER)
    report.add_info("Experiment:")
    add_input_parameters(report, data)
    add_experiment_parameters(report, data)
    add_strategy_parameters(report, data)
    #
    report.add_info(" ")
    report.add_info(DIVIDER)
    report.add_info("Log files:")
    title = "IDXREF.LP"
    report.add_log_file(
        title,
        "Final IDXREF.LP",
        str(input_dir / "characterisation" / "03_XDS" / f"{title}")
    )
    title = "stratcal.stdout"
    report.add_log_file(
        title,
        "Strategy calculation log",
        str(input_dir /  "characterisation" / "06_stratcal" / f"{title}")
    )

    return report


def load_stratcal_data(experiment : MxExperiment, stratcal_stdout : Path):
    """ Add staracal-specific data to MXLIMS experiment

    :param experiment:
    :param stratcal_stdout:
    :return:
    """
    # Extract data from log file
    expdata = {}
    sweepdata = []
    header = None
    for line in open(stratcal_stdout):
        if line.startswith("HEADER:"):
            header = line.split()
        elif line.startswith("STRATEGY:"):
            fields = line.split()
            expdata["strategy_type"] = fields[1]
            expdata["strategy_variant"] = fields[2]
            expdata["strategy_symmetry"] = fields[3]
            expdata["strategy_subtype"] = fields[4]
        elif header and line.startswith("SWEEP:"):
            dd1 = dict(zip(header, line.split()))
            sweepdata.append({"sweep_kind": dd1["typ"]})

    # Add data to MXLIMS
    if expdata:
        gphl_extensions = experiment.extensions.setdefault("workflow.gphl.co", {})
        gphl_extensions.update(expdata)
    if sweepdata:
        sweeps = experiment.results
        if len(sweeps) == len(sweepdata):
            for indx, sweep in enumerate(sweeps):
                dd1 = sweepdata[ii]
                gphl_extensions = sweep.extensions.setdefault("workflow.gphl.co", {})
                gphl_extensions.update(dd1)
        else:
            raise Warning("Stratcal.stdout sweeps do not match MXLIms input sweeps")



def add_input_parameters(report, data):

    wfdata = data["gphl_workflow"]
    # Input parameters
    title = "Input parameters"
    columns = [
        "Expected Space group",
        "Crystal classes",
        "Relative radiation sensitivity",
        "Crystal thickness [µ]"
    ]
    rows = [
        [
            wfdata["input_space_group"],
             " ".join(wfdata["crystal_classes"]),
            f"{wfdata.get('relative_rad_sensitivity', 1.0):.3f}",
            f"{wfdata.get('crystal_thickness', 0.0):.1f}",
        ]
    ]
    #
    report.add_table(title, columns, rows)

def add_experiment_parameters(report, data):

    wfdata = data["gphl_workflow"]
    # Input parameters
    title = "Experiment parameters"
    wavelengths = wfdata["wavelengths"]
    columns = []
    row = []
    if len(wavelengths) == 1:
        columns.append(f"Wavelength [{ANGSTROM}]")
        row.append(f"{wavelengths[0]:.3f}")
    else:
        for indx in range(len(wavelengths)):
            columns.append(f"Wavelength{indx+1} [{ANGSTROM}]")
            row.append(f"{wavelengths[indx]:.3f}")

    columns.append(f"Resolution [{ANGSTROM}]")
    row.append(f"{wfdata['resolution']:.3f}")
    columns.append("Exposure [s]")
    row.append(f"{wfdata['exposure_time']:.4f}")
    columns.append("Image width [°]")
    row.append(f"{wfdata['image_width']:.2f}")
    columns.append("Transmission [%]")
    row.append(f"{wfdata['transmission']:.2f}")
    columns.append("Total dose [MGy]")
    row.append(f"{wfdata['total_radiation_dose']:.3f}")
    #
    report.add_table(title, columns, [row])


def add_strategy_parameters(report, data):
    wfdata = data["gphl_workflow"]
    title = "GPhL experimental strategy"
    columns = []
    row = []

    columns.append("Strategy")
    row.append(f"{wfdata['strategy']}")
    columns.append("Variant")
    row.append(f"{data['strategy_variant']}")
    columns.append("Subtype")
    row.append(f"{data['strategy_subtype']}")
    columns.append("Strategy symmetry")
    row.append(f"{data['strategy_symmetry']}")
    columns.append("Repetitions #")
    row.append(f"{wfdata['repetition_count']}")
    columns.append("Wavelengths #")
    row.append(f"{len(wfdata['wavelengths'])}")
    columns.append("Total length [°]")
    multiple = wfdata['repetition_count'] * len(wfdata['wavelengths'])
    row.append(f"{wfdata['strategy_length'] * multiple:.1f}")
    #
    report.add_table(title, columns, [row])

    report.add_info(f"Raw data directory:\t {data['data_directory']}")

    title = "Sweeps"
    columns = [
        "File name",
        "Kappa [°]",
        "Phi [°]",
        "Omega start [°]",
        "Width [°]",
        "First image number"
    ]
    if len(data["gphl_workflow"]["wavelengths"]) > 1:
        columns.append(f"Wavelength [{ANGSTROM}]")
    rows = []
    for sweep in data["sweeps"]:
        row = [
            f"{sweep['file_name']}",
            f"{sweep['kappa']:.1f}",
            f"{sweep['kappa_phi']:.1f}",
            f"{sweep['omega']:.1f}",
            f"{sweep['width']:.1f}",
            f"{sweep['image_start_num']}"
        ]
        if len(data["gphl_workflow"]["wavelengths"]) > 1:
            row.append(f"{sweep['wavelength']:.3f}")
        rows.append(row)
    #
    report.add_table(title, columns, rows)

def add_indexing_table(report, indexing_solutions):

    columns = [
        "Lattice character",
        "Bravais lattice",
        "Quality of fit",
        f"a [{ANGSTROM}]",
        f"b [{ANGSTROM}]",
        f"c [{ANGSTROM}]",
        "alpha [°]",
        "beta [°]",
        "gamma [°]",
    ]
    tags = [
        "lattice_character",
        "bravais_lattice",
        "quality_of_fit",
        "a",
        "b",
        "c",
        "alpha",
        "beta",
        "gamma",
    ]
    if len(indexing_solutions) == 1:
        title = "Selected indexing solution"
        rows = [list(indexing_solutions[0][tag] for tag in tags)]
    else:
        title = "Indexing solutions"
        count = len(list(dd0 for dd0 in indexing_solutions if dd0.get("is_consistent")))
        count += 3
        rows = list(list(row[tag] for tag in tags) for row in indexing_solutions[:count])
        endrow = list(" " for tag in tags)
        endrow[0] = "..."
        rows.append(endrow)
    report.add_table(title, columns, rows)

if __name__ == "__main__":

    from argparse import ArgumentParser, RawTextHelpFormatter

    parser = ArgumentParser(
        prog="gphl_reporting.py",
        formatter_class=RawTextHelpFormatter,
        prefix_chars="--",
        description="""
Generation of experiment reports from MXLIMS files
        """,
    )

    parser.add_argument(
        "inputfile", metavar="inputfile", help="input mxlims experiment file\n"
    )

    parser.add_argument(
        "--procdir",
        metavar="processing_dir",
        help=("Name of proceass data directory for experiment. "
              "Must contain (nested) stratcal.stdout\n"),
    )

    parser.add_argument(
        "--output",
        metavar="output_dir",
        help=("Name of output directory. By default directory containing input file\n"),
    )

    argsobj = parser.parse_args()
    options_dict = vars(argsobj)

    # print("CMD: {" ".join(sys.argv))}"

    make_report(**options_dict)

