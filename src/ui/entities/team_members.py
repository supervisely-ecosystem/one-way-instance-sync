import os
from typing import List, Union
import requests
import supervisely as sly
from supervisely.app.widgets import Progress
from supervisely import TeamInfo
from supervisely.api.module_api import ApiField
from supervisely.api.user_api import UserInfo
from supervisely.api.role_api import RoleInfo

# Disabled users will be skipped
# Restricted users will be unrestricted

EMAILS_HIDDEN_MESSAGE = (
    "The new team members can't be added: this API token can't see their email addresses. "
    "Please connect with the token of an admin or manager of the source team, "
    "or synchronize without new members."
)


def are_emails_hidden(api: sly.Api, team_id: int) -> bool:
    """Community shows the emails of a team only to its admins and managers, and refuses the others to sort by them."""
    try:
        api.post(
            "members.list",
            {ApiField.TEAM_ID: team_id, ApiField.SORT: "email", ApiField.PER_PAGE: 1},
            raise_error=True,
        )
    except requests.exceptions.HTTPError as error:
        if error.response.status_code == 403:
            return True
        raise
    return False


def needs_hidden_emails(dst_api: sly.Api, src_api: sly.Api, team_id: int, logins: List[str]) -> bool:
    """Whether accounts would be created without the email that the source has for them."""
    return (
        len(logins) > 0
        and are_emails_hidden(src_api, team_id)
        and any(dst_api.user.get_info_by_login(login) is None for login in logins)
    )


def import_team_members(
    dst_api: sly.Api,
    src_api: sly.Api,
    team_id: str,
    members_collapse: Union[sly.app.widgets.Transfer, List],
    default_password: str,
    progress: Progress,
    ignore_scenario: bool,
    is_autorestart:bool = False,
):
    foreign_team: TeamInfo = src_api.team.get_info_by_id(team_id)
    dst_team: TeamInfo = dst_api.team.get_info_by_name(foreign_team.name)
    if dst_team is None:
        dst_team = dst_api.team.create(name=foreign_team.name, description=foreign_team.description)

    existing_members: List[UserInfo] = dst_api.user.get_team_members(team_id=dst_team.id)
    existing_members_map = {
        member.login: {"id": member.id, "role": member.role} for member in existing_members
    }

    # incoming_members: List[UserInfo] = src_api.user.get_team_members(team_id=foreign_team.id)
    # incoming_members_map = [
    # src_api.user.get_info_by_login(member)
    # for member in members_collapse.get_transferred_items()
    # ]
    if isinstance(members_collapse, List) and is_autorestart:
        incoming_users_names = members_collapse
    else:
        incoming_users_names = members_collapse.get_transferred_items()
    incoming_users = [
        user
        for user in src_api.user.get_team_members(team_id)
        if user.login in incoming_users_names
    ]

    roles_map = {role.role: role.id for role in dst_api.role.get_list()}
    incoming_members = sorted(incoming_users, key=lambda user_info: user_info.role)
    with progress(
        message=f"Import team members from {foreign_team.name}", total=len(incoming_members)
    ) as pbar:
        for incoming_member in incoming_members:
            add_member_to_team(
                dst_api=dst_api,
                team=dst_team,
                member=incoming_member,
                default_password=default_password,
                existing_members_map=existing_members_map,
                roles_map=roles_map,
                ignore_scenario=ignore_scenario,
                pbar=pbar,
            )


def add_member_to_team(
    dst_api: sly.Api,
    team: TeamInfo,
    member: UserInfo,
    default_password: str,
    existing_members_map: dict,
    roles_map: dict,
    ignore_scenario: bool,
    pbar,
):
    if member.login in existing_members_map:
        sly.logger.info(f"User: '{member.login}' already exists")
        if ignore_scenario:
            pbar.update()
            return
        if existing_members_map[member.login]["role"] != member.role:
            dst_api.user.change_team_role(
                existing_members_map[member.login]["id"], team.id, roles_map[member.role]
            )
            sly.logger.info(f"User: '{member.login}' role has been changed")
    else:
        res_user = dst_api.user.get_info_by_login(member.login)
        if res_user is None:
            if not member.email:
                sly.logger.warning(
                    f"User: '{member.login}' is created without an email, the source team shows none"
                )
            res_user = dst_api.user.create(
                login=member.login,
                password=default_password,
                is_restricted=False,
                name=member.name or "",
                email=member.email or "",
            )
        if res_user.disabled:
            sly.logger.info(f"User: '{member.login}' is disabled. User will be ignored")
            pbar.update()
            return
        try:
            dst_api.user.add_to_team_by_login(member.login, team.id, roles_map[member.role])
        except:
            dst_api.user.add_to_team_by_login(member.login, team.id, roles_map["annotator"])

        sly.logger.info(f"User: '{member.login}' has been added to team '{team.name}'")
    pbar.update()
