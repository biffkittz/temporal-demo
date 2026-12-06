# syntax=docker/dockerfile:1
# One build stage for the whole solution, three small runtime images (targets): worker, mock, console.
# All images run as the non-root "app" user that ships with the .NET images.

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Directory.Build.props ./
COPY src/TollProcessing.Core/TollProcessing.Core.csproj src/TollProcessing.Core/
COPY src/TollProcessing.Worker/TollProcessing.Worker.csproj src/TollProcessing.Worker/
COPY src/TollProcessing.MockServices/TollProcessing.MockServices.csproj src/TollProcessing.MockServices/
COPY src/TollProcessing.OpsConsole/TollProcessing.OpsConsole.csproj src/TollProcessing.OpsConsole/
RUN dotnet restore src/TollProcessing.Worker/TollProcessing.Worker.csproj \
 && dotnet restore src/TollProcessing.MockServices/TollProcessing.MockServices.csproj \
 && dotnet restore src/TollProcessing.OpsConsole/TollProcessing.OpsConsole.csproj
COPY src/ src/
RUN dotnet publish src/TollProcessing.Worker -c Release -o /out/worker --no-restore \
 && dotnet publish src/TollProcessing.MockServices -c Release -o /out/mock --no-restore \
 && dotnet publish src/TollProcessing.OpsConsole -c Release -o /out/console --no-restore

# Temporal workers (all roles + bootstrap). The Temporal .NET SDK ships its Rust core as a native lib (glibc).
FROM mcr.microsoft.com/dotnet/runtime:10.0 AS worker
WORKDIR /app
COPY --from=build /out/worker .
USER $APP_UID
ENTRYPOINT ["dotnet", "TollProcessing.Worker.dll"]

# Simulated external systems.
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS mock
WORKDIR /app
COPY --from=build /out/mock .
RUN mkdir -p /data/ftp /data/externals && chown -R $APP_UID /data
ENV DATA_DIR=/data/ftp STATE_DIR=/data/externals
USER $APP_UID
ENTRYPOINT ["dotnet", "TollProcessing.MockServices.dll"]

# Ops console (control panel + plate review UI).
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS console
WORKDIR /app
COPY --from=build /out/console .
USER $APP_UID
ENTRYPOINT ["dotnet", "TollProcessing.OpsConsole.dll"]
