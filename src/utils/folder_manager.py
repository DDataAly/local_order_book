from pathlib import Path
from datetime import datetime


run_folder_name_format = '%d.%m.%Y_%H.%M.%S'

def create_run_folder(timestamp:str) -> Path:
    parent_folder = Path(__file__).parent.parent.parent/Path('snapshots_dir')
    run_folder = Path(timestamp)
    (parent_folder/run_folder).mkdir(parents=True)
    return (parent_folder/run_folder)


def folder_remover(folder_to_remove: Path) -> None:
    for item in folder_to_remove.iterdir():
        if not item.is_file():
            raise ValueError ('Number of folders in snapshots directory has reached maximum, but oldest folder can not be deleted as it contains non-file objects')
    for item in folder_to_remove.iterdir():
        item.unlink()
    folder_to_remove.rmdir()
    

def clean_up_old_folders(snapshot_dir: Path, max_num_records =3):
    folders_in_snapshot_dir = [item for item in snapshot_dir.iterdir() if item.is_dir()]
    folders_in_snapshot_dir.sort(key = lambda folder_name:datetime.strptime(folder_name.name,run_folder_name_format)  )
    while len(folders_in_snapshot_dir)>max_num_records:
        folder_to_remove = folders_in_snapshot_dir.pop(0)
        folder_remover(folder_to_remove)


# def failing_ops():
#     print("The time of code execution begin is : ", datetime.now().ctime())
#     time.sleep(5)
#     print("The time of code continuation begin is : ", time.ctime())
#     # raise ValueError



# run_folder_name_format = '%d.%m.%Y_%H.%M.%S'
# run_time = datetime.now().strftime(run_folder_name_format)
# run_folder = create_run_folder(run_time)
# try:
#     failing_ops()
# except Exception:
#     folder_remover(run_folder)
#     pass
# clean_up_old_folders(run_folder.parent, run_folder_name_format)


# import pathlib
# pathlib.Path(__file__).parent.resolve()


# import time
# from pathlib import Path
# dates = [ Path('01.01.2027_10.00.00'), Path('31.12.2026_10.00.00')]
# # first_date =str(dates[0])
# # first_date_time_format = time.strptime(first_date,'%d.%m.%Y_%H.%M.%S')

# formated_dates = [time.strptime(str(folder_date),'%d.%m.%Y_%H.%M.%S') for folder_date in dates ]
# print(formated_dates)
# formated_dates.sort()
# print(formated_dates)

# a=[{'s':14}, {'d':2}, {'k':8}]
# for item in a:
#     item [list(item.keys())[0]]
#     print(item[key])
# a=[]
# a.sort(key=lambda item:  item [list(item.keys())[0]])
# print(a)



# def clean_up_old_folders(snapshot_dir: Path):
#     folders_in_snapshot_dir = [item for item in snapshot_dir.iterdir() if item.is_dir()]
#     folders_in_snapshot_dir_date_format = [time.strptime(str(folder_name.relative_to(snapshot_dir)),'%d.%m.%Y_%H.%M.%S') for folder_name in folders_in_snapshot_dir]
#     folders_in_snapshot_dir_date_format.sort()
#     while len(folders_in_snapshot_dir_date_format)>3:
#         date_to_remove = folders_in_snapshot_dir_date_format.pop(0)
#         folder_to_remove = snapshot_dir/Path(time.strftime('%d.%m.%Y_%H.%M.%S',date_to_remove))
#         folder_remover(folder_to_remove)

# def create_snapshots_dir() -> Path:
#     # path related to main.py because this is where this function is called from
#     # snapshot_dir = Path(__file__).parent.mkdir(parents=True, exist_ok=True)
#     folder_name = Path('snapshots_dir')
#     folder_directory = Path(__file__).parent.parent.parent
#     snapshot_dir = (folder_directory/folder_name)
#     snapshot_dir.mkdir(parents=True, exist_ok=True)
#     return snapshot_dir


# def create_snapshot_folder(snapshot_dir: Path, timestamp:str) -> Path:
#     run_folder_name = Path(timestamp)
#     (snapshot_dir/run_folder_name).mkdir(parents=True)
#     print(f'done! run folder is here: {(snapshot_dir/run_folder_name)}')
#     return (snapshot_dir/run_folder_name)

# def create_run_folder(timestamp:str) -> Path:
#     snapshot_dir = create_snapshots_dir() #Path
#     run_folder = create_snapshot_folder(snapshot_dir, timestamp)
#     return run_folder
