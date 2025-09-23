# :octicons-person-16: How to create a Snowflake User

!!! info "Access Approval"

    Before proceeding with any access request :

    * ✅ **Manager Approval :** Every access request must be approved by our manager
    * 🔒 **PI Role Requests :** If the request is for a PI role, approval must come from the supervisor of the user who submitted the request

### 🔧 Add User in Azure DevOps

- Logging in to the Azure Portal using your **Cloud Admin user** , then search for the Enterprise Application **SnowflakeforAAD_Prod** and navigate to **Manage > Users and groups**

<figure markdown>
![normalization](./assets/snfl_aad.png){: style="width:500px"}
</figure>

- Check if the user already exists in Azure Active Directory. If not, click on **+ Add user/group** to add the user.
- Search for the user you want to add, then click on **Select** to assign them.
<figure markdown>
![normalization](./assets/add_user.png){: style="width:400px"}
</figure>

### 🔄 Synchronize with Snowflake

- Return to the previous page and navigate to the **Provisioning** section. To provision the user in Snowflake, click on **Quick Actions** and select **Provision on demand**. Enter the user's email address and click on **Provision** to complete the process.
<figure markdown>
![normalization](./assets/bereitstellung.png){: style="width:500px"}
</figure>
- To verify that everything is working as expected, log in to your Snowflake account. Under the **Admin** section, go to **Users and Roles**. Enter the user's email address and check whether the user already exists,

### 🛠️ Add user and its role assignments to **Titan Core: Snowflake infrastructure-as-code**

- [x] Activate your virtual environment

```console
    $ .venv/scripts/activate
```

- [x] Use the ticket number as the name of your branch to ensure traceability and consistency.
- [x] Navigate to the titan folder and open the [users.yml](https://dev.azure.com/dglecom/DataHub/_git/Dbt?path=/titan/users.yml)
- [x] Once you've reviewed the ticket details and understood the user's requirements, assign them the appropriate role necessary to perform their tasks effectively.

```
   - role: X_XXXX
    to_user: "X.XXXX@DOUGLAS.XX"
```

### 📌 Additional Recommendations

- Role Naming Convention: Follow a consistent naming convention when creating new roles to ensure clarity and maintainability. Follow this [link](https://nice-stone-0c41def03.5.azurestaticapps.net/devops/rbac), to find the naming conventions used for service access and functional roles.
- Testing Access: After assigning or creating a role, verify that the user can access only the intended resources and functions.
- Collaboration: If you're unsure about the appropriate role or function access, consult with your team or the responsible data owner.

!!! tip "Missing role"

    If no suitable role exists, a new one must be created by first defining it in the **global_func_roles.yml** file, then assigning it to the appropriate role group, granting access to the necessary functions, and finally linking the function access to the user.
